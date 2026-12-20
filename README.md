# Sistema Hospitalar Distribuído — Plataforma InterSCity

Sistema distribuído para ingestão, catalogação, descoberta, atuação e análise de telemetria hospitalar sintética, integralmente migrado do antigo middleware Apache Kafka para a arquitetura de microsserviços da plataforma **InterSCity** (`v0.2.1`, commit `3162c3cdc3be6cc95932ee6bcffd450c635a5661`) com mensageria **RabbitMQ/AMQP 0-9-1**.

## Arquitetura Migrada

- **API Gateway (`interscity/services/api_gateway.py`, `:8000`):** Entrada centralizada, roteamento (`/adaptor`, `/catalog`, `/collector`, `/discovery`, `/actuator`, `/dados`), balanceamento entre réplicas, Circuit Breaker, JWT e TLS/HTTPS.
- **Resource Adaptor (`interscity/services/resource_adaptor.py`, `:8001`):** Integração de dispositivos/sensores hospitalares e publicação no exchange `data_stream`.
- **Resource Cataloguer (`interscity/services/resource_cataloguer.py`, `:8002`):** Catálogo de recursos e capacidades hospitalares (`SQLite WAL` / `PostgreSQL`).
- **Data Collector (`interscity/services/data_collector.py`, `:8003`):** Consumo AMQP com deduplicação idempotente, DLQ (`interscity.dlx` -> `interscity.dlq`) e persistência histórica (`SQLite WAL` / `MongoDB`).
- **Resource Discoverer (`interscity/services/resource_discoverer.py`, `:8004`):** Descoberta distribuída por capacidades, faixas numéricas (`gte`/`lte`/`eq`) e raio geográfico.
- **Actuator Controller (`interscity/services/actuator_controller.py`, `:8005`):** Envio e rastreamento de comandos a atuadores hospitalares.
- **Resource Viewer (`visualizacao/monitor.py`, `:5000`):** Painel de observabilidade SSE.

## Resultados Experimentais Reais (Resumo)

Foram executadas **64 campanhas experimentais** totalizando **15.111.074 operações** (`99,99998%` de sucesso), incluindo **10.010.000 mensagens RabbitMQ** (até `5.000.000` em campanha única) e **4.190.000 operações de persistência** (até `2.000.000` em campanha única).

- Gráficos PNG e SVG: `results/charts/` (40 arquivos)
- Relatórios PDF: `results/reports/` (8 PDFs + `results/processed/consolidated_summary.json`)

## Documentação Completa

- [ARQUITETURA_INTERSCITY.md](ARQUITETURA_INTERSCITY.md)
- [MIGRACAO_HOSPITALAR.md](MIGRACAO_HOSPITALAR.md)
- [FLUXO_DE_MENSAGERIA.md](FLUXO_DE_MENSAGERIA.md)
- [INSTALACAO.md](INSTALACAO.md)
- [TESTES.md](TESTES.md)
- [BENCHMARK.md](BENCHMARK.md)
- [ANALISE_DE_DESEMPENHO.md](ANALISE_DE_DESEMPENHO.md)
- [LIMITACOES.md](LIMITACOES.md)
- [REPRODUCAO_EXPERIMENTAL.md](REPRODUCAO_EXPERIMENTAL.md)
