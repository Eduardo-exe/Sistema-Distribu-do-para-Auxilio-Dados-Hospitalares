# Fluxo de Mensageria RabbitMQ / AMQP (InterSCity v0.2.1)

## 1. Topologia Real de Exchanges, Filas e Routing Keys

Implementada em `interscity/common/rabbitmq.py` sobre **RabbitMQ 4.4.0** (AMQP 0-9-1), espelhando os exchanges oficiais do `interscity-platform` v0.2.1:

| Exchange (Topic, Durable) | Publicador | Routing Key | Fila Consumidora (Durable) | Binding Key | Consumidor |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `resource_create` | Resource Cataloguer | `<uuid>[.sensor][.actuator]` | `data-collector.resource.create` | `#.sensor.#` | Data Collector |
| `resource_create` | Resource Cataloguer | `<uuid>[.sensor][.actuator]` | `actuator-controller.resource.create` | `#.actuator.#` | Actuator Controller |
| `resource_update` | Resource Cataloguer | `<uuid>[.sensor][.actuator][.<fields>]` | `data-collector.resource.update` | `#.sensor.#` | Data Collector |
| `resource_update` | Resource Cataloguer | `<uuid>[.sensor][.actuator][.<fields>]` | `actuator-controller.resource.update` | `#.actuator.#` | Actuator Controller |
| `data_stream` | Resource Adaptor | `<uuid>.<capability>[.location]` | `data-collector.data.stream` | `#` | Data Collector |
| `data_stream` | Resource Adaptor | `<uuid>.<capability>.location` | `resource-cataloguer.location.update` | `#.#.location` | Resource Cataloguer |
| `resource.actuate.create` | Actuator Controller | `<uuid>.<capability>` | `resource-adaptor.actuate.notify` | `#` | Resource Adaptor |
| `resource.actuate.status` | Resource Adaptor | `<uuid>.<capability>` | `actuator-controller.command.status` | `#` | Actuator Controller |
| `interscity.dlx` (Fanout) | Dead Letter Exchange | — | `interscity.dlq` | `""` | Auditoria / Reprocessamento |

## 2. Semântica Real de Entrega, Confirmação e Idempotência

- **Publicação:** `publisher_confirms=True` nos canais dos microsserviços (e `DeliveryMode.PERSISTENT` para eventos de domínio). No benchmark de estresse puro (`bench_rabbitmq.py`), `DeliveryMode.NOT_PERSISTENT` e `publisher_confirms=False` são explicitamente registrados para medir o teto do broker em memória.
- **Consumo e Confirmação:** `no_ack=False` com `prefetch_count` configurável (`RABBITMQ_PREFETCH=100` padrão). O consumidor envia `ack()` somente após validação e enfileiramento no lote de persistência.
- **Mensagens Inválidas (DLQ):** Payloads JSON malformados ou sem `routing_key` válida são rejeitados com `message.reject(requeue=False)`, sendo roteados automaticamente para `interscity.dlx` -> `interscity.dlq`.
- **Idempotência:** O `Data Collector` verifica `message_id` (e mantém índice `UNIQUE` em `sensor_values.event_id` com `INSERT OR IGNORE`), garantindo que reentregas ou mensagens duplicadas não gerem registros duplicados no banco.
- **Recuperação:** Filas duráveis retêm mensagens quando um consumidor (`data-collector`) é interrompido e as entregam automaticamente após a reconexão.
