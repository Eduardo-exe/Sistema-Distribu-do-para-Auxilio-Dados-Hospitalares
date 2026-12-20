"""Ponte InterSCity Middleware — Substitui apenas o Apache Kafka na topologia original (4 servidores + Load Balancer).

Consome eventos do exchange `data_stream` (RabbitMQ/InterSCity) e replica para os
4 servidores hospitalares originais (`server-01`..`server-04`) ou via Load Balancer.
"""

import asyncio
import json
import os
import sys

import httpx
from aio_pika.abc import AbstractIncomingMessage

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from interscity.common.config import EXCHANGE_DATA_STREAM, RABBITMQ_URL
from interscity.common.rabbitmq import InterSCityAMQPClient
from interscity.common.security import configure_structured_logger

logger = configure_structured_logger("interscity.bridge_legacy")

SERVERS = [
    s.strip()
    for s in os.getenv(
        "HOSPITAL_SERVERS",
        "http://localhost:8001,http://localhost:8002,http://localhost:8003,http://localhost:8004",
    ).split(",")
    if s.strip()
]


async def run_bridge() -> None:
    amqp = InterSCityAMQPClient(url=RABBITMQ_URL)
    await amqp.connect()
    client = httpx.AsyncClient(timeout=5.0)

    async def on_message(msg: AbstractIncomingMessage) -> None:
        async with msg.process(requeue=True):
            data = json.loads(msg.body.decode("utf-8"))
            # Converte payload data_stream de volta para DadosPaciente se necessário
            payload = {
                "paciente_id": int(data.get("paciente_id", 1)),
                "frequencia_cardiaca": int(data.get("frequencia_cardiaca", data.get("value", 80))),
                "spo2": int(data.get("spo2", 97)),
                "pressao_sistolica": int(data.get("pressao_sistolica", 120)),
                "pressao_diastolica": int(data.get("pressao_diastolica", 80)),
                "temperatura": float(data.get("temperatura", 36.6)),
                "deteccao_queda": str(data.get("deteccao_queda", "No")),
                "doenca_prevista": str(data.get("doenca_prevista", "Normal")),
                "precisao_dados": int(data.get("precisao_dados", 95)),
                "alerta_freq_cardiaca": str(data.get("alerta_freq_cardiaca", "NORMAL")),
                "alerta_spo2": str(data.get("alerta_spo2", "NORMAL")),
                "alerta_pressao": str(data.get("alerta_pressao", "NORMAL")),
                "alerta_temperatura": str(data.get("alerta_temperatura", "NORMAL")),
            }
            await asyncio.gather(
                *[client.post(f"{srv}/dados", json=payload) for srv in SERVERS],
                return_exceptions=True,
            )

    await amqp.subscribe(
        EXCHANGE_DATA_STREAM,
        "interscity.legacy_bridge.fanout",
        "#",
        on_message,
    )
    logger.info("Ponte InterSCity -> Servidores Originais ativa (%s)", SERVERS)
    try:
        await asyncio.Future()
    finally:
        await client.aclose()
        await amqp.close()


if __name__ == "__main__":
    asyncio.run(run_bridge())
