"""Cliente RabbitMQ/AMQP oficial para comunicação assíncrona do InterSCity."""

import json
import uuid
from typing import Awaitable, Callable, Dict, Optional

import aio_pika
from aio_pika import DeliveryMode, ExchangeType, Message
from aio_pika.abc import AbstractChannel, AbstractIncomingMessage, AbstractRobustConnection

from interscity.common.config import (
    EXCHANGE_ACTUATE_CREATE,
    EXCHANGE_ACTUATE_STATUS,
    EXCHANGE_DATA_STREAM,
    EXCHANGE_DLX,
    EXCHANGE_RESOURCE_CREATE,
    EXCHANGE_RESOURCE_UPDATE,
    QUEUE_DLQ,
    RABBITMQ_PREFETCH,
    RABBITMQ_URL,
)
from interscity.common.security import configure_structured_logger

logger = configure_structured_logger("interscity.rabbitmq")

INTERSCITY_EXCHANGES = (
    EXCHANGE_RESOURCE_CREATE,
    EXCHANGE_RESOURCE_UPDATE,
    EXCHANGE_DATA_STREAM,
    EXCHANGE_ACTUATE_CREATE,
    EXCHANGE_ACTUATE_STATUS,
)


class InterSCityAMQPClient:
    """Gerencia conexão robusta AMQP, exchanges tópicas InterSCity, DLQ e confirmações."""

    def __init__(self, url: str = RABBITMQ_URL, prefetch: int = RABBITMQ_PREFETCH):
        self.url = url
        self.prefetch = prefetch
        self.connection: Optional[AbstractRobustConnection] = None
        self.channel: Optional[AbstractChannel] = None
        self.exchanges: Dict[str, aio_pika.abc.AbstractExchange] = {}
        self.dlx: Optional[aio_pika.abc.AbstractExchange] = None

    async def connect(self, publisher_confirms: bool | None = None) -> None:
        import os
        if publisher_confirms is None:
            publisher_confirms = os.getenv("RABBITMQ_PUBLISHER_CONFIRMS", "true").lower() == "true"
        self.connection = await aio_pika.connect_robust(self.url)
        self.channel = await self.connection.channel(
            publisher_confirms=publisher_confirms
        )
        await self.channel.set_qos(prefetch_count=self.prefetch)

        # Dead Letter Exchange e Dead Letter Queue para mensagens inválidas/falhas
        self.dlx = await self.channel.declare_exchange(
            EXCHANGE_DLX, ExchangeType.FANOUT, durable=True
        )
        dlq = await self.channel.declare_queue(QUEUE_DLQ, durable=True)
        await dlq.bind(self.dlx)

        for ex_name in INTERSCITY_EXCHANGES:
            self.exchanges[ex_name] = await self.channel.declare_exchange(
                ex_name, ExchangeType.TOPIC, durable=True
            )
        logger.info("Conectado ao RabbitMQ e exchanges InterSCity declaradas.")

    async def close(self) -> None:
        if self.channel and not self.channel.is_closed:
            await self.channel.close()
        if self.connection and not self.connection.is_closed:
            await self.connection.close()

    async def publish(
        self,
        exchange_name: str,
        routing_key: str,
        payload: dict,
        message_id: Optional[str] = None,
        persistent: bool = True,
    ) -> str:
        if not self.channel or self.channel.is_closed:
            await self.connect()
        exchange = self.exchanges.get(exchange_name)
        if exchange is None:
            exchange = await self.channel.declare_exchange(
                exchange_name, ExchangeType.TOPIC, durable=True
            )
            self.exchanges[exchange_name] = exchange

        msg_id = message_id or str(uuid.uuid4())
        body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        message = Message(
            body=body,
            content_type="application/json",
            message_id=msg_id,
            delivery_mode=DeliveryMode.PERSISTENT if persistent else DeliveryMode.NOT_PERSISTENT,
        )
        await exchange.publish(message, routing_key=routing_key)
        return msg_id

    async def subscribe(
        self,
        exchange_name: str,
        queue_name: str,
        routing_key: str,
        handler: Callable[[AbstractIncomingMessage], Awaitable[None]],
    ) -> aio_pika.abc.AbstractQueue:
        if not self.channel or self.channel.is_closed:
            await self.connect()
        exchange = self.exchanges[exchange_name]
        queue = await self.channel.declare_queue(
            queue_name,
            durable=True,
            auto_delete=False,
            arguments={"x-dead-letter-exchange": EXCHANGE_DLX},
        )
        await queue.bind(exchange, routing_key=routing_key)
        await queue.consume(handler, no_ack=False)
        logger.info(
            "Inscrito na fila %s (exchange=%s, routing_key=%s)",
            queue_name,
            exchange_name,
            routing_key,
        )
        return queue
