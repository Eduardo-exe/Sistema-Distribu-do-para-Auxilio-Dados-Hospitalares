# Arquitetura InterSCity Hospitalar

## 1. Referência Oficial da Plataforma

Esta arquitetura é fundamentada diretamente na plataforma **InterSCity** (Universidade de São Paulo — IME-USP):

- **Repositório oficial:** https://gitlab.com/interscity/interscity-platform
- **Versão de referência:** `v0.2.1` (commit `3162c3cdc3be6cc95932ee6bcffd450c635a5661`)
- **Documentação oficial:** https://gitlab.com/interscity/interscity-platform/docs (commit `017eac21a6c6b9824e7b1d1f039fa9244f04ee18`)
- **Artigos científicos:**
  - Del Esposte et al. (2017) — *InterSCity: A Scalable Microservice-based Open Source Platform for Smart Cities* (SMARTGREENS)
  - Del Esposte et al. (2019) — *Design and evaluation of a scalable smart city software platform with large-scale simulations* (FGCS, DOI: `10.1016/j.future.2018.10.026`)

## 2. Diagrama da Arquitetura Migrada

```mermaid
flowchart TB
    Client["Clientes / Sensores / Equipes Médicas (HTTP/REST)"] --> GW["API Gateway (:8000)\nAutenticação JWT, Roteamento, Circuit Breaker"]
    GW -->|/adaptor/* e /dados| RA["Resource Adaptor (:8001)\nAdaptação Hospitalar e Publicação AMQP"]
    GW -->|/catalog/*| RC["Resource Cataloguer (:8002)\nMetadados e Capacidades Hospitalares"]
    GW -->|/collector/* e /dados| DC["Data Collector (:8003)\nSéries Temporais e Último Estado"]
    GW -->|/discovery/*| RD["Resource Discoverer (:8004)\nDescoberta Contextual e Geográfica"]
    GW -->|/actuator/*| AC["Actuator Controller (:8005)\nComandos a Atuadores Hospitalares"]

    RA -->|HTTP POST /resources| RC
    RD -->|HTTP GET /resources| RC
    RD -->|HTTP GET /resources/data/last| DC

    RA -->|AMQP topic: data_stream| RMQ[("RabbitMQ 4.4.0\nAMQP 0-9-1")]
    RC -->|AMQP topic: resource_create / resource_update| RMQ
    AC -->|AMQP topic: resource.actuate.create| RMQ
    RA -->|AMQP topic: resource.actuate.status| RMQ

    RMQ -->|data-collector.data.stream| DC
    RMQ -->|data-collector.resource.create/update| DC
    RMQ -->|resource-cataloguer.location.update| RC
    RMQ -->|actuator-controller.resource.create/update/status| AC
    RMQ -->|resource-adaptor.actuate.notify| RA
    RMQ -->|Dead Letter Exchange: interscity.dlx| DLQ["Dead Letter Queue (interscity.dlq)"]

    RC --> DB_CAT[("SQLite WAL\ncatalog.db")]
    DC --> DB_COL[("SQLite WAL\ncollector.db")]
    AC --> DB_ACT[("SQLite WAL\nactuator.db")]
```

## 3. Microsserviços Implementados

| Microsserviço | Módulo | Porta Padrão | Responsabilidade | Persistência |
| :--- | :--- | :--- | :--- | :--- |
| **API Gateway** | `interscity/services/api_gateway.py` | `8000` | Entrada centralizada, roteamento, balanceamento entre réplicas, Circuit Breaker, emissão/validação JWT | Stateless |
| **Resource Adaptor** | `interscity/services/resource_adaptor.py` | `8001` | Integração de dispositivos/sensores hospitalares, conversão `DadosPaciente` -> `data_stream`, webhooks de atuadores | Stateless |
| **Resource Cataloguer** | `interscity/services/resource_cataloguer.py` | `8002` | Cadastro e consulta de recursos e capacidades (`HOSPITAL_CAPABILITIES`), notificação `resource_create`/`resource_update` | `catalog.db` |
| **Data Collector** | `interscity/services/data_collector.py` | `8003` | Consumo assíncrono RabbitMQ, deduplicação idempotente, persistência em lote e consulta histórica/último valor | `collector.db` |
| **Resource Discoverer** | `interscity/services/resource_discoverer.py` | `8004` | Descoberta distribuída combinando metadados estáticos (Cataloguer) e valores dinâmicos (Collector) com filtros `gte`/`lte`/`eq` e raio geográfico | Stateless |
| **Actuator Controller** | `interscity/services/actuator_controller.py` | `8005` | Recepção de comandos (`POST /commands`), despacho AMQP e rastreamento de status (`pending` -> `processed`) | `actuator.db` |
| **Resource Viewer** | `visualizacao/monitor.py` | `5000` | Painel de observabilidade SSE e inspeção do cluster | Stateless |

## 4. Adaptação ao Domínio Hospitalar e LGPD

O modelo genérico de recursos e capacidades do InterSCity foi especializado em `interscity/hospital_domain.py`:
- **Capacidades hospitalares pré-registradas:** `frequencia_cardiaca`, `spo2`, `pressao_sistolica`, `pressao_diastolica`, `temperatura`, `deteccao_queda`, `doenca_prevista`, `precisao_dados`, `alerta_clinico`, `ocupacao_leito`, `disponibilidade_equipamento`, `consumo_energia`, `umidade_ambiente`, `estado_operacional`, `alarme_uti`, `bomba_infusao_fluxo`.
- **Segurança e Privacidade (LGPD):**
  - Pseudonimização determinística (`pac_<sha256>`) em logs estruturados via `sanitize_log_payload()`.
  - Redação de campos clínicos sensíveis (`doenca_prevista`, `nome`, `cpf`, `prontuario`) nos logs.
  - Autenticação JWT (`HS256`) configurável via `INTERSCITY_AUTH_ENABLED` e `INTERSCITY_JWT_SECRET`.
  - Uso exclusivo de dados sintéticos em todos os testes e benchmarks.
