"""Benchmark real de mensageria RabbitMQ/AMQP (escala até 5.000.000 de mensagens)."""

import argparse
import asyncio
import json
import time
from typing import Dict, List

import aio_pika
from aio_pika import DeliveryMode, ExchangeType, Message

from experiments.common import (
    SystemResourceSampler,
    build_execution_record,
    save_execution_result,
)
from interscity.common.config import EXCHANGE_DATA_STREAM, RABBITMQ_URL


async def run_rabbitmq_campaign(
    volume: int,
    consumers: int = 4,
    prefetch: int = 500,
    payload_bytes: int = 256,
    publishers: int = 4,
    scenario: str = "progressive",
) -> Dict:
    sampler = SystemResourceSampler(interval_s=0.5)
    sampler.start()

    queue_name = f"bench.data_stream.{volume}.{consumers}.{prefetch}"
    base_payload = {
        "paciente_id": 1001,
        "value": 98,
        "frequencia_cardiaca": 98,
        "spo2": 97,
        "pad": "x" * max(0, payload_bytes - 140),
    }
    raw_body_template = json.dumps(base_payload, separators=(",", ":")).encode("utf-8")

    conn_pub = await aio_pika.connect_robust(RABBITMQ_URL)
    conn_sub = await aio_pika.connect_robust(RABBITMQ_URL)

    ch_setup = await conn_sub.channel()
    exchange_setup = await ch_setup.declare_exchange(EXCHANGE_DATA_STREAM, ExchangeType.TOPIC, durable=True)
    q_setup = await ch_setup.declare_queue(queue_name, durable=True, auto_delete=True)
    await q_setup.purge()
    await q_setup.bind(exchange_setup, routing_key="bench.#")
    await ch_setup.close()

    published_accepted = 0
    published_failed = 0
    consumed_count = 0
    acked_count = 0
    redelivered_count = 0
    latencies_ms: List[float] = []
    done_event = asyncio.Event()
    sample_stride = max(1, volume // 5000)

    # Consumidores
    sub_channels = []
    for _ in range(consumers):
        ch = await conn_sub.channel()
        await ch.set_qos(prefetch_count=prefetch)
        q = await ch.declare_queue(queue_name, durable=True, auto_delete=True)

        async def _on_msg(msg: aio_pika.abc.AbstractIncomingMessage) -> None:
            nonlocal consumed_count, acked_count, redelivered_count
            consumed_count += 1
            if msg.redelivered:
                redelivered_count += 1
            if msg.timestamp is not None and (consumed_count % sample_stride == 0):
                # timestamp em segundos float via headers se presente
                pass
            if msg.headers and "ts_ns" in msg.headers and (consumed_count % sample_stride == 0):
                dt_ms = (time.perf_counter_ns() - int(msg.headers["ts_ns"])) / 1_000_000.0
                if dt_ms >= 0:
                    latencies_ms.append(dt_ms)
            await msg.ack()
            acked_count += 1
            if acked_count >= volume:
                done_event.set()

        await q.consume(_on_msg, no_ack=False)
        sub_channels.append(ch)

    # Publicadores concorrentes
    t0 = time.perf_counter()
    per_pub = volume // publishers
    rem = volume % publishers

    async def _publisher(pub_idx: int, count: int) -> None:
        nonlocal published_accepted, published_failed
        ch = await conn_pub.channel(publisher_confirms=False)
        ex = await ch.declare_exchange(EXCHANGE_DATA_STREAM, ExchangeType.TOPIC, durable=True)
        rk = f"bench.{pub_idx}.frequencia_cardiaca"
        for i in range(count):
            try:
                headers = {"ts_ns": time.perf_counter_ns()} if (i % sample_stride == 0) else None
                m = Message(
                    body=raw_body_template,
                    content_type="application/json",
                    delivery_mode=DeliveryMode.NOT_PERSISTENT,
                    headers=headers,
                )
                await ex.publish(m, routing_key=rk)
                published_accepted += 1
            except Exception:
                published_failed += 1
            if i % 2000 == 0:
                await asyncio.sleep(0)
        await ch.close()

    pub_tasks = [
        asyncio.create_task(_publisher(i, per_pub + (1 if i < rem else 0)))
        for i in range(publishers)
    ]
    await asyncio.gather(*pub_tasks)
    pub_duration_s = time.perf_counter() - t0

    try:
        await asyncio.wait_for(done_event.wait(), timeout=max(30.0, volume / 5000.0))
    except asyncio.TimeoutError:
        pass
    total_duration_s = time.perf_counter() - t0

    for ch in sub_channels:
        await ch.close()
    await conn_pub.close()
    await conn_sub.close()

    sys_stats = sampler.stop()
    pub_mps = published_accepted / max(pub_duration_s, 0.0001)
    cons_mps = acked_count / max(total_duration_s, 0.0001)

    record = build_execution_record(
        category="rabbitmq",
        scenario=f"{scenario}_v{volume}_c{consumers}_p{prefetch}_b{payload_bytes}",
        planned_ops=volume,
        executed_ops=published_accepted + published_failed,
        success_ops=acked_count,
        failed_ops=max(0, (published_accepted - acked_count) + published_failed),
        duration_s=total_duration_s,
        concurrency=publishers + consumers,
        latencies_ms=latencies_ms,
        sys_stats=sys_stats,
        extra={
            "volume": volume,
            "consumers": consumers,
            "publishers": publishers,
            "prefetch": prefetch,
            "payload_bytes": len(raw_body_template),
            "published_accepted": published_accepted,
            "published_failed": published_failed,
            "consumed_count": consumed_count,
            "acked_count": acked_count,
            "redelivered_count": redelivered_count,
            "lost_count": max(0, published_accepted - acked_count),
            "publish_duration_s": round(pub_duration_s, 4),
            "publish_throughput_mps": round(pub_mps, 2),
            "consume_throughput_mps": round(cons_mps, 2),
        },
    )
    save_execution_result(record, raw_rows=sys_stats.get("samples"))
    return record


async def run_all_rabbitmq() -> List[Dict]:
    results = []
    # 8.1 Volumes progressivos obrigatórios (10k até 5M)
    for vol in (10_000, 50_000, 100_000, 250_000, 500_000, 1_000_000, 2_000_000, 5_000_000):
        print(f"[RabbitMQ] Executando volume={vol:,}...")
        r = await run_rabbitmq_campaign(volume=vol, consumers=4, prefetch=500, payload_bytes=256, scenario="progressive")
        print(f"  -> pub={r['extra']['publish_throughput_mps']:.0f} msg/s | cons={r['extra']['consume_throughput_mps']:.0f} msg/s | acked={r['extra']['acked_count']:,}/{vol:,} | p99={r['latency_ms']['p99']:.2f}ms")
        results.append(r)

    # 8.3 Variação de prefetch e consumidores em 100k
    for pref in (10, 100, 500, 1000):
        r = await run_rabbitmq_campaign(volume=100_000, consumers=4, prefetch=pref, payload_bytes=256, scenario="prefetch")
        results.append(r)
    for cons in (1, 2, 4, 8):
        r = await run_rabbitmq_campaign(volume=100_000, consumers=cons, prefetch=500, payload_bytes=256, scenario="consumers")
        results.append(r)
    for psize in (256, 1024, 4096):
        r = await run_rabbitmq_campaign(volume=100_000, consumers=4, prefetch=500, payload_bytes=psize, scenario="payload")
        results.append(r)
    return results


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--volume", type=int, default=0)
    args = parser.parse_args()
    if args.volume > 0:
        asyncio.run(run_rabbitmq_campaign(args.volume))
    else:
        asyncio.run(run_all_rabbitmq())
