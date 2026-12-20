"""Configuração centralizada dos microsserviços InterSCity Hospitalar."""

import os


def _env_int(name: str, default: int) -> int:
    return int(os.getenv(name, str(default)))


def _env_bool(name: str, default: bool) -> bool:
    return os.getenv(name, str(default).lower()).lower() in ("1", "true", "yes", "on")


# RabbitMQ / AMQP
RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "localhost")
RABBITMQ_PORT = _env_int("RABBITMQ_PORT", 5672)
RABBITMQ_MGMT_PORT = _env_int("RABBITMQ_MGMT_PORT", 15672)
RABBITMQ_USER = os.getenv("RABBITMQ_USER", "guest")
RABBITMQ_PASS = os.getenv("RABBITMQ_PASS", "guest")
RABBITMQ_VHOST = os.getenv("RABBITMQ_VHOST", "/")
RABBITMQ_URL = os.getenv(
    "RABBITMQ_URL",
    f"amqp://{RABBITMQ_USER}:{RABBITMQ_PASS}@{RABBITMQ_HOST}:{RABBITMQ_PORT}{RABBITMQ_VHOST}",
)
RABBITMQ_PREFETCH = _env_int("RABBITMQ_PREFETCH", 100)

# Exchanges oficiais do InterSCity v0.2.1
EXCHANGE_RESOURCE_CREATE = "resource_create"
EXCHANGE_RESOURCE_UPDATE = "resource_update"
EXCHANGE_DATA_STREAM = "data_stream"
EXCHANGE_ACTUATE_CREATE = "resource.actuate.create"
EXCHANGE_ACTUATE_STATUS = "resource.actuate.status"
EXCHANGE_DLX = "interscity.dlx"

# Queues principais
QUEUE_COLLECTOR_RESOURCE_CREATE = "data-collector.resource.create"
QUEUE_COLLECTOR_RESOURCE_UPDATE = "data-collector.resource.update"
QUEUE_COLLECTOR_DATA_STREAM = "data-collector.data.stream"
QUEUE_CATALOG_LOCATION_UPDATE = "resource-cataloguer.location.update"
QUEUE_ACTUATOR_RESOURCE_CREATE = "actuator-controller.resource.create"
QUEUE_ACTUATOR_RESOURCE_UPDATE = "actuator-controller.resource.update"
QUEUE_ACTUATOR_COMMAND_STATUS = "actuator-controller.command.status"
QUEUE_ADAPTOR_ACTUATE_NOTIFY = "resource-adaptor.actuate.notify"
QUEUE_DLQ = "interscity.dlq"

# URLs dos microsserviços
GATEWAY_URL = os.getenv("GATEWAY_URL", "http://localhost:8000")
ADAPTOR_URL = os.getenv("ADAPTOR_URL", "http://localhost:8001")
CATALOG_URL = os.getenv("CATALOG_URL", "http://localhost:8002")
COLLECTOR_URL = os.getenv("COLLECTOR_URL", "http://localhost:8003")
DISCOVERER_URL = os.getenv("DISCOVERER_URL", "http://localhost:8004")
ACTUATOR_URL = os.getenv("ACTUATOR_URL", "http://localhost:8005")
VIEWER_URL = os.getenv("VIEWER_URL", "http://localhost:5000")

# Lista de backends para escalabilidade horizontal no Gateway
ADAPTOR_BACKENDS = [
    u.strip() for u in os.getenv("ADAPTOR_BACKENDS", ADAPTOR_URL).split(",") if u.strip()
]
COLLECTOR_BACKENDS = [
    u.strip() for u in os.getenv("COLLECTOR_BACKENDS", COLLECTOR_URL).split(",") if u.strip()
]

# Persistência
DB_DIR = os.getenv("INTERSCITY_DB_DIR", "databases/interscity")
CATALOG_DB_PATH = os.getenv("CATALOG_DB_PATH", os.path.join(DB_DIR, "catalog.db"))
COLLECTOR_DB_PATH = os.getenv("COLLECTOR_DB_PATH", os.path.join(DB_DIR, "collector.db"))
ACTUATOR_DB_PATH = os.getenv("ACTUATOR_DB_PATH", os.path.join(DB_DIR, "actuator.db"))

# Segurança e LGPD
AUTH_ENABLED = _env_bool("INTERSCITY_AUTH_ENABLED", False)
JWT_SECRET = os.getenv("INTERSCITY_JWT_SECRET", "interscity-hospital-dev-secret-change-in-prod")
JWT_ALGORITHM = "HS256"
RATE_LIMIT_RPS = _env_int("INTERSCITY_RATE_LIMIT_RPS", 0)  # 0 = desabilitado em benchmark
