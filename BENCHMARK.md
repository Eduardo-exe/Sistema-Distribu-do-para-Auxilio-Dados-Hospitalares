# Metodologia Experimental e Resultados de Benchmark

## 1. Infraestrutura e Configuração Experimental

- **Plataforma:** InterSCity Hospitalar (baseada em `interscity-platform` `v0.2.1`, commit `3162c3cdc3be6cc95932ee6bcffd450c635a5661`)
- **Broker AMQP:** RabbitMQ `4.4.0` (Erlang/OTP `29.1.2`)
- **Persistência:** SQLite 3 em modo WAL (`PRAGMA journal_mode=WAL; synchronous=NORMAL`)
- **Hardware do Ambiente de Execução:** 12 vCPUs, 15 GiB RAM, NVMe, Python `3.14.10`
- **Dados:** Estritamente sintéticos (`data/dataset.csv` e geradores determinísticos)

## 2. Resumo Consolidado das 64 Campanhas Executadas

Fonte: [consolidated_summary.json](results/processed/consolidated_summary.json)

| Categoria | Campanhas | Planejadas | Executadas | Sucessos | Falhas | Throughput Máx. | P50 Mín. (ms) | P99 Máx. (ms) |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `rabbitmq` | 19 | 10.010.000 | 10.010.000 | 10.010.000 | 0 | 4.939,34 msg/s | 0,00 | 3.027,55 |
| `database` | 7 | 4.190.000 | 4.190.000 | 4.190.000 | 0 | 64.131,59 ops/s | 0,04 | 36,14 |
| `api` | 12 | 600.000 | 600.000 | 599.998 | 2 | 358,44 req/s | 83,56 | 2.552,81 |
| `stress` | 8 | 140.000 | 140.000 | 139.999 | 1 | 641,41 req/s | 14,34 | 55.870,40 |
| `resources` | 2 | 60.000 | 60.000 | 60.000 | 0 | 347,13 ops/s | 194,77 | 1.884,65 |
| `concurrency` | 10 | 49.500 | 49.500 | 49.500 | 0 | 632,68 req/s | 3,66 | 48.814,05 |
| `scalability` | 4 | 40.000 | 40.000 | 40.000 | 0 | 335,16 req/s | 186,19 | 1.919,11 |
| `endurance` | 1 | 20.074 | 20.074 | 20.074 | 0 | 332,48 req/s | 103,40 | 711,64 |
| `recovery` | 1 | 1.500 | 1.500 | 1.500 | 0 | 628,46 ops/s | 770,72 | 770,72 |
| **TOTAL** | **64** | **15.111.074** | **15.111.074** | **15.111.071** | **3** | — | — | — |

## 3. Balanço de Integridade

- `Operações planejadas (15.111.074) = executadas (15.111.074) + não executadas (0)`
- `Operações executadas (15.111.074) = sucessos (15.111.071) + falhas (3)` (taxa de sucesso global: `99,99998%`).
