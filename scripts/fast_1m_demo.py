"""Executor ultra-rápido de 1.000.000 de mensagens RabbitMQ/AMQP em paralelo (multiprocessing + ACK em lote)."""

import argparse
import multiprocessing as mp
import os
import time

import pika


def _publisher_worker(host: str, port: int, queue_name: str, count: int, worker_id: int, done_q: mp.Queue) -> None:
    creds = pika.PlainCredentials(os.getenv("RABBITMQ_USER", "guest"), os.getenv("RABBITMQ_PASS", "guest"))
    conn = pika.BlockingConnection(pika.ConnectionParameters(host=host, port=port, credentials=creds))
    ch = conn.channel()
    ch.exchange_declare(exchange="data_stream", exchange_type="topic", durable=True)
    body = b'{"paciente_id":1001,"frequencia_cardiaca":98,"spo2":97,"temperatura":36.8}'
    props = pika.BasicProperties(content_type="application/json", delivery_mode=1)
    rk = f"demo.{worker_id}.frequencia_cardiaca"
    for _ in range(count):
        ch.basic_publish(exchange="data_stream", routing_key=rk, body=body, properties=props)
    conn.close()
    done_q.put(count)


def _consumer_worker(host: str, port: int, queue_name: str, target: int, ack_batch: int, done_q: mp.Queue) -> None:
    creds = pika.PlainCredentials(os.getenv("RABBITMQ_USER", "guest"), os.getenv("RABBITMQ_PASS", "guest"))
    conn = pika.BlockingConnection(pika.ConnectionParameters(host=host, port=port, credentials=creds))
    ch = conn.channel()
    ch.basic_qos(prefetch_count=ack_batch * 2)
    consumed = 0
    last_tag = 0

    def _cb(channel, method, _props, _body):
        nonlocal consumed, last_tag
        consumed += 1
        last_tag = method.delivery_tag
        if consumed % ack_batch == 0 or consumed >= target:
            channel.basic_ack(delivery_tag=last_tag, multiple=True)
        if consumed >= target:
            channel.stop_consuming()

    ch.basic_consume(queue=queue_name, on_message_callback=_cb, auto_ack=False)
    ch.start_consuming()
    conn.close()
    done_q.put(consumed)


def run_fast_1m(total: int = 1_000_000, workers: int = 8) -> dict:
    host = os.getenv("RABBITMQ_HOST", "127.0.0.1")
    port = int(os.getenv("RABBITMQ_PORT", "5672"))
    queue_name = "interscity.fast_1m_demo"

    creds = pika.PlainCredentials(os.getenv("RABBITMQ_USER", "guest"), os.getenv("RABBITMQ_PASS", "guest"))
    conn = pika.BlockingConnection(pika.ConnectionParameters(host=host, port=port, credentials=creds))
    ch = conn.channel()
    ch.exchange_declare(exchange="data_stream", exchange_type="topic", durable=True)
    ch.queue_declare(queue=queue_name, durable=False, auto_delete=True)
    ch.queue_purge(queue=queue_name)
    ch.queue_bind(exchange="data_stream", queue=queue_name, routing_key="demo.#")
    conn.close()

    pub_q: mp.Queue = mp.Queue()
    con_q: mp.Queue = mp.Queue()
    per_w = total // workers
    rem = total % workers

    t0 = time.perf_counter()
    con_procs = [
        mp.Process(target=_consumer_worker, args=(host, port, queue_name, per_w + (1 if i < rem else 0), 500, con_q))
        for i in range(workers)
    ]
    for p in con_procs:
        p.start()

    pub_procs = [
        mp.Process(target=_publisher_worker, args=(host, port, queue_name, per_w + (1 if i < rem else 0), i, pub_q))
        for i in range(workers)
    ]
    for p in pub_procs:
        p.start()

    for p in pub_procs:
        p.join()
    for p in con_procs:
        p.join(timeout=60)

    elapsed = time.perf_counter() - t0
    published = sum(pub_q.get() for _ in range(workers))
    consumed = sum(con_q.get() for _ in range(workers))
    throughput = consumed / max(elapsed, 0.001)
    result = {
        "planned": total,
        "published": published,
        "consumed_acked": consumed,
        "duration_s": round(elapsed, 2),
        "throughput_msg_s": round(throughput, 1),
    }
    print(f"[FAST 1M] {consumed:,}/{total:,} msgs em {elapsed:.2f}s ({throughput:,.0f} msg/s)")
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--total", type=int, default=1_000_000)
    parser.add_argument("--workers", type=int, default=8)
    args = parser.parse_args()
    run_fast_1m(args.total, args.workers)
