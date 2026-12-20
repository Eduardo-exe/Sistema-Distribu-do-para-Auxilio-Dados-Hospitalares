"""Testes reais de Estresse (Saturação), Resistência (Endurance) e Recuperação/Tolerância a Falhas."""

import argparse
import asyncio
import json
import os
import subprocess
import sys
import tempfile
import time
from typing import Dict, List

import aio_pika
import httpx
from aio_pika import ExchangeType, Message

from experiments.bench_api_and_resources import run_http_load, start_interscity_stack, stop_stack
from experiments.common import (
    SystemResourceSampler,
    build_execution_record,
    save_execution_result,
)
from interscity.common.config import EXCHANGE_DATA_STREAM, QUEUE_DLQ, RABBITMQ_URL


async def run_stress_campaign() -> List[Dict]:
    """Aumenta carga progressivamente até identificar saturação e crescimento de latência."""
    results = []
    procs, gw_url, _ = start_interscity_stack(num_adaptors=2, base_port=19300)
    try:
        for conc in (10, 50, 100, 250, 500, 1000, 1500, 2000):
            vol = max(10_000, conc * 20)
            print(f"[Stress] conc={conc}, vol={vol:,}...")
            r = await run_http_load(gw_url, "stress", f"ramp_c{conc}", vol, concurrency=conc, mode="post_stream")
            print(f"  -> {r['throughput_ops_s']:.0f} req/s | err={r['error_rate_pct']:.2f}% | p99={r['latency_ms']['p99']:.2f}ms")
            results.append(r)
    finally:
        stop_stack(procs)
    return results


async def run_endurance_campaign(duration_s: int = 120, concurrency: int = 50) -> Dict:
    """Executa carga sustentada medindo variação de latência e memória ao longo do tempo."""
    procs, gw_url, _ = start_interscity_stack(num_adaptors=2, base_port=19400)
    sampler = SystemResourceSampler(interval_s=1.0)
    sampler.start()

    success_ops = 0
    failed_ops = 0
    latencies_ms: List[float] = []
    timeline_rows: List[Dict] = []

    try:
        limits = httpx.Limits(max_connections=concurrency + 20, max_keepalive_connections=concurrency)
        async with httpx.AsyncClient(base_url=gw_url, timeout=10.0, limits=limits) as client:
            reg = await client.post("/adaptor/resources", json={"description": "Monitor Endurance", "capabilities": ["frequencia_cardiaca"], "status": "active"})
            res_uuid = reg.json()["data"]["uuid"]
            body = {"data": {"frequencia_cardiaca": [{"value": 88, "timestamp": "2026-12-03T23:00:00Z"}]}}

            t_start = time.perf_counter()
            stop_at = t_start + duration_s
            sec_bucket_lats: List[float] = []
            sec_bucket_ok = 0
            last_tick = t_start

            async def _worker() -> None:
                nonlocal success_ops, failed_ops, sec_bucket_ok
                while time.perf_counter() < stop_at:
                    op_t0 = time.perf_counter()
                    try:
                        r = await client.post(f"/adaptor/resources/{res_uuid}/data", json=body)
                        dt = (time.perf_counter() - op_t0) * 1000.0
                        if r.status_code < 300:
                            success_ops += 1
                            sec_bucket_ok += 1
                            sec_bucket_lats.append(dt)
                            if len(latencies_ms) < 20_000:
                                latencies_ms.append(dt)
                        else:
                            failed_ops += 1
                    except Exception:
                        failed_ops += 1

            async def _ticker() -> None:
                nonlocal sec_bucket_lats, sec_bucket_ok, last_tick
                while time.perf_counter() < stop_at:
                    await asyncio.sleep(1.0)
                    now = time.perf_counter()
                    dt_s = max(now - last_tick, 0.001)
                    avg_l = sum(sec_bucket_lats) / len(sec_bucket_lats) if sec_bucket_lats else 0.0
                    timeline_rows.append({
                        "elapsed_s": round(now - t_start, 1),
                        "throughput_rps": round(sec_bucket_ok / dt_s, 2),
                        "avg_latency_ms": round(avg_l, 3),
                    })
                    sec_bucket_lats = []
                    sec_bucket_ok = 0
                    last_tick = now

            await asyncio.gather(*([_worker() for _ in range(concurrency)] + [_ticker()]))
            actual_dur = time.perf_counter() - t_start
    finally:
        stop_stack(procs)

    sys_stats = sampler.stop()
    # Mesclar amostras de sistema com timeline
    samples = sys_stats.get("samples", [])
    for idx, row in enumerate(timeline_rows):
        if idx < len(samples):
            row["cpu_percent"] = samples[idx]["cpu_percent"]
            row["ram_used_mb"] = samples[idx]["ram_used_mb"]

    total_exec = success_ops + failed_ops
    record = build_execution_record(
        category="endurance",
        scenario=f"sustained_{duration_s}s_c{concurrency}",
        planned_ops=total_exec,
        executed_ops=total_exec,
        success_ops=success_ops,
        failed_ops=failed_ops,
        duration_s=actual_dur,
        concurrency=concurrency,
        latencies_ms=latencies_ms,
        sys_stats=sys_stats,
        extra={"target_duration_s": duration_s},
    )
    save_execution_result(record, raw_rows=timeline_rows)
    return record


async def run_recovery_campaigns() -> List[Dict]:
    """Simula falhas reais: reinício de Data Collector com backlog RabbitMQ, DLQ e idempotência."""
    results = []
    tmpdir = tempfile.mkdtemp(prefix="interscity_rec_")
    env = os.environ.copy()
    env["PYTHONPATH"] = os.getcwd()
    env["CATALOG_DB_PATH"] = os.path.join(tmpdir, "catalog.db")
    env["COLLECTOR_DB_PATH"] = os.path.join(tmpdir, "collector.db")
    env["CATALOG_URL"] = "http://127.0.0.1:19502"

    cat_proc = subprocess.Popen([sys.executable, "-m", "interscity.services.resource_cataloguer", "--port", "19502", "--db-path", env["CATALOG_DB_PATH"]], env=env)
    col_proc = subprocess.Popen([sys.executable, "-m", "interscity.services.data_collector", "--port", "19503", "--db-path", env["COLLECTOR_DB_PATH"]], env=env)
    adp_proc = subprocess.Popen([sys.executable, "-m", "interscity.services.resource_adaptor", "--port", "19501", "--catalog-url", env["CATALOG_URL"]], env=env)

    try:
        for _ in range(40):
            try:
                if httpx.get("http://127.0.0.1:19501/health", timeout=1.0).status_code == 200 and httpx.get("http://127.0.0.1:19503/health", timeout=1.0).status_code == 200:
                    break
            except Exception:
                pass
            time.sleep(0.2)

        sampler = SystemResourceSampler(interval_s=0.2)
        sampler.start()

        async with httpx.AsyncClient(timeout=10.0) as client:
            reg = await client.post("http://127.0.0.1:19501/resources", json={"description": "Monitor Recovery", "capabilities": ["frequencia_cardiaca"], "status": "active"})
            res_uuid = reg.json()["data"]["uuid"]

            # Fase 1: envia 500 eventos normais
            for i in range(500):
                await client.post(f"http://127.0.0.1:19501/resources/{res_uuid}/data", json={"data": {"frequencia_cardiaca": [{"value": 80 + (i % 20), "timestamp": f"2026-12-03T23:00:{i:05d}Z"}]}})

            # Fase 2: derruba Data Collector durante envio de mais 1000 eventos (backlog RabbitMQ)
            t_fail = time.perf_counter()
            col_proc.terminate()
            col_proc.wait(timeout=5)
            for i in range(500, 1500):
                await client.post(f"http://127.0.0.1:19501/resources/{res_uuid}/data", json={"data": {"frequencia_cardiaca": [{"value": 80 + (i % 20), "timestamp": f"2026-12-03T23:01:{i:05d}Z"}]}})

            # Fase 3: reinicia Data Collector e mede tempo até drenar todas as 1500 mensagens
            t_restart = time.perf_counter()
            col_proc = subprocess.Popen([sys.executable, "-m", "interscity.services.data_collector", "--port", "19503", "--db-path", env["COLLECTOR_DB_PATH"]], env=env)
            recovered_count = 0
            for _ in range(80):
                try:
                    h = await client.get("http://127.0.0.1:19503/health", timeout=1.0)
                    if h.status_code == 200:
                        recovered_count = h.json().get("stored_records", 0)
                        if recovered_count >= 1500:
                            break
                except Exception:
                    pass
                await asyncio.sleep(0.25)
            recovery_time_s = time.perf_counter() - t_restart
            total_dur = time.perf_counter() - t_fail

            # Fase 4: Testa DLQ com 20 mensagens inválidas e idempotência com 50 duplicadas
            conn = await aio_pika.connect_robust(RABBITMQ_URL)
            ch = await conn.channel()
            ex = await ch.declare_exchange(EXCHANGE_DATA_STREAM, ExchangeType.TOPIC, durable=True)
            for _ in range(20):
                await ex.publish(Message(body=b"{INVALID_JSON"), routing_key=f"{res_uuid}.frequencia_cardiaca")
            dup_body = json.dumps({"value": 99, "timestamp": "2026-12-03T23:59:59Z"}).encode()
            for _ in range(50):
                await ex.publish(Message(body=dup_body, message_id="dup-fixed-id-001"), routing_key=f"{res_uuid}.frequencia_cardiaca")
            await asyncio.sleep(0.5)
            dlq_q = await ch.declare_queue(QUEUE_DLQ, durable=True)
            dlq_depth = dlq_q.declaration_result.message_count
            await conn.close()

            final_stored = (await client.get("http://127.0.0.1:19503/health")).json().get("stored_records", 0)

        sys_stats = sampler.stop()
        rec = build_execution_record(
            category="recovery",
            scenario="collector_restart_dlq_idempotency",
            planned_ops=1500,
            executed_ops=1500,
            success_ops=min(1500, recovered_count),
            failed_ops=max(0, 1500 - recovered_count),
            duration_s=total_dur,
            concurrency=1,
            latencies_ms=[recovery_time_s * 1000.0],
            sys_stats=sys_stats,
            extra={
                "recovery_time_s": round(recovery_time_s, 3),
                "recovered_records": recovered_count,
                "lost_records": max(0, 1500 - recovered_count),
                "dlq_routed_invalid": dlq_depth,
                "final_stored_with_1_deduped": final_stored,
                "idempotency_verified": final_stored == 1501,
            },
        )
        save_execution_result(rec)
        results.append(rec)
    finally:
        for p in (adp_proc, col_proc, cat_proc):
            p.terminate()
            try:
                p.wait(timeout=5)
            except subprocess.TimeoutExpired:
                p.kill()
    return results


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--endurance-s", type=int, default=60)
    args = parser.parse_args()
    asyncio.run(run_stress_campaign())
    asyncio.run(run_endurance_campaign(duration_s=args.endurance_s))
    asyncio.run(run_recovery_campaigns())
