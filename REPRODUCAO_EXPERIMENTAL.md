# Guia de Reprodução Experimental

## 1. Requisitos e Preparação

```bash
./venv/bin/python scripts/interscity_cli.py install
```

## 2. Execução das Campanhas Individuais

```bash
# 1. Mensageria RabbitMQ (10k até 5M mensagens + prefetch + consumidores + payload)
./venv/bin/python scripts/interscity_cli.py bench-rabbitmq

# 2. Persistência SQLite WAL (10k até 2M operações + leituras concorrentes)
./venv/bin/python scripts/interscity_cli.py bench-persistence

# 3. API REST, Gerenciamento de Recursos, Concorrência (1..2000 VUs) e Escalabilidade (1..4 instâncias)
./venv/bin/python scripts/interscity_cli.py bench-api

# 4. Estresse, Resistência e Recuperação/Tolerância a Falhas
./venv/bin/python scripts/interscity_cli.py bench-stress --duration 120
# Para resistência prolongada (30 min / 1h / 3h):
./venv/bin/python scripts/interscity_cli.py bench-endurance --duration 1800
```

## 3. Processamento, Gráficos e Relatórios PDF

```bash
./venv/bin/python scripts/interscity_cli.py charts
./venv/bin/python scripts/interscity_cli.py reports
```

## 4. Campanha Completa Sequencial

```bash
./venv/bin/python scripts/interscity_cli.py full-campaign --duration 120
```

Todos os resultados brutos e metadados são gravados sem sobrescrita em `results/executions/*.json` e `results/raw/<categoria>/*.csv`.
