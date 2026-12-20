# Migração Arquitetural do Sistema Hospitalar para InterSCity

## 1. Inventário da Arquitetura Original (Backup: branch `backup-original-kafka`)

| Componente Original | Responsabilidade | Problemas / Limitações Identificadas | Componente Correspondente (InterSCity) | Estratégia de Migração |
| :--- | :--- | :--- | :--- | :--- |
| `middleware/config.py`, `produtor.py`, `consumidor.py`, `replicador.py` | Broker Apache Kafka KRaft (:9092), tópicos, partições e Consumer Groups | Acoplamento ao modelo de replicação fanout manual; ausência de catálogo de recursos e descoberta semântica | **RabbitMQ 4.4.0** + `interscity/common/rabbitmq.py` | Remoção integral do Kafka; adoção das 5 topic exchanges oficiais do InterSCity e DLQ |
| `load_balancer/balancer.py` | Balanceamento HTTP entre 4 instâncias `server/app.py` | Roteamento restrito a `/dados`; sem autenticação JWT nem roteamento por microsserviço | **API Gateway** (`interscity/services/api_gateway.py`) | Substituição da entrada centralizada com roteamento `/adaptor`, `/catalog`, `/collector`, `/discovery`, `/actuator` e compatibilidade `/dados` |
| `server/app.py` + `server/database.py` | API FastAPI monolítica por nó + SQLite | Mistura ingestão, catálogo e consulta histórica no mesmo processo | **Resource Adaptor**, **Resource Cataloguer**, **Data Collector** | Separação em microsserviços desacoplados conforme InterSCity v0.2.1 |
| `client/csv_sender.py`, `multi_medicos.py`, `medico_consulta.py` | Emissão CSV e consulta médica | Flag `--via-kafka` acoplada ao `KafkaProducer` | Clientes atualizados para **API Gateway InterSCity** | Remoção de dependências Kafka; manutenção do fluxo clínico sintético |
| `docker-compose.yml` | Orquestração Kafka + 4 servidores | Contêiner `apache/kafka` e consumidores Kafka | `docker-compose.yml` InterSCity + RabbitMQ + Prometheus + Grafana | Substituição completa da topologia de contêineres |

## 2. Componentes Kafka Removidos

- Diretório `middleware/` (`__init__.py`, `config.py`, `produtor.py`, `consumidor.py`, `replicador.py`)
- Teste `tests/test_kafka_middleware.py`
- Dependência `kafka-python-ng` em `requirements.txt`
- Serviços `kafka`, `consumidor`, `produtor` e volume `kafka_data` em `docker-compose.yml`
- Referências a `--via-kafka` em `client/csv_sender.py` e `client/multi_medicos.py`

## 3. Funcionalidades Hospitalares Preservadas

- Recepção e validação estrita (`DadosPaciente`) de sinais vitais sintéticos (`POST /dados`).
- Consulta histórica por paciente (`GET /dados/{paciente_id}`) e listagem paginada (`GET /dados`).
- Leitura progressiva dos datasets sintéticos (`data/dataset.csv` com 3.000.000 de linhas e `data/dataset_medico_*.csv` com 1.000.000 de linhas cada).
- Tolerância a falhas, fila de retenção/DLQ, deduplicação idempotente e painel de observabilidade (`visualizacao/monitor.py`).
