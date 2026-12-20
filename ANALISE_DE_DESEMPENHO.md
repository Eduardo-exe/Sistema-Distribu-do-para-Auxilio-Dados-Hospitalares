# Análise de Desempenho, Gargalos e Escalabilidade

## 1. Mensageria Assíncrona (RabbitMQ 4.4.0)

- **Comportamento medido:** O throughput sustentado manteve-se estável entre **4.670 e 4.939 msg/s** em toda a faixa de `10.000` até **`5.000.000` de mensagens**, com **0 perdas** (`5.000.000/5.000.000` confirmadas).
- **Gargalo identificado:** A limitação a ~4,8k msg/s decorre do cliente Python (`aio-pika` em único event loop enviando `ack` individual por mensagem), e não da saturação do broker RabbitMQ.

## 2. Persistência (SQLite WAL em Lote)

- **Comportamento medido:** A escrita em lote atingiu **164.543 ops/s** em 10k e sustentou **62.519 ops/s** em **2.000.000 de registros** (arquivo final `557,9 MB`), com **22.035 leituras/s** concorrentes e **100% de integridade** após reabertura do banco.
- **Gargalo identificado:** Crescimento do índice B-Tree em `event_id` e `paciente_id` reduz gradualmente a taxa de inserção de 164k para 62k ops/s conforme o arquivo ultrapassa 500 MB.

## 3. API REST, Concorrência e Ponto de Saturação

- **Ponto ótimo (Concorrência):** Pico de **632,68 req/s** em `10` usuários virtuais (`P95 = 23,03 ms`).
- **Ponto de saturação (Estresse):** A partir de `50` VUs ocorre degradação progressiva por contenção de proxy HTTP síncrono/assíncrono no `API Gateway` em processo único, chegando a `162 req/s` e `P99 = 55.870 ms` em `2.000` VUs (mantendo `0,00%` de erros HTTP).
- **Escalabilidade Horizontal:** Ao escalar apenas o `Resource Adaptor` de 1 para 4 instâncias mantendo 1 instância do `API Gateway`, o throughput permaneceu na faixa de ~335 req/s, comprovando que o **API Gateway em instância única é o gargalo da camada HTTP**.

## 4. Recuperação e Tolerância a Falhas

- Na queda simulada do `Data Collector` durante o envio de `1.500` eventos, **0 mensagens foram perdidas** (retidas na fila durável `data-collector.data.stream` do RabbitMQ e drenadas automaticamente no reinício).
- Todas as `20` mensagens JSON inválidas injetadas foram roteadas para `interscity.dlq`, e `50` mensagens duplicadas com mesmo `message_id` resultaram em apenas `1` registro persistido (idempotência validada).
