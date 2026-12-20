#!/usr/bin/env bash
set -euo pipefail

# Uso: ./deploy/start_node.sh <role> [env_file]
# Roles: gateway | adaptor | cataloguer | collector | discoverer | actuator

ROLE="${1:?Informe o papel do nó: gateway|adaptor|cataloguer|collector|discoverer|actuator}"
ENV_FILE="${2:-deploy/.env.multihost.example}"

if [ -f "$ENV_FILE" ]; then
    set -a
    source "$ENV_FILE"
    set +a
fi

PY="${PYTHON_BIN:-./venv/bin/python}"
export PYTHONPATH="$(pwd)"

case "$ROLE" in
    gateway)
        EXTRA_SSL=""
        if [ -n "${TLS_CERTFILE:-}" ] && [ -n "${TLS_KEYFILE:-}" ]; then
            EXTRA_SSL="--ssl-certfile $TLS_CERTFILE --ssl-keyfile $TLS_KEYFILE"
        fi
        exec "$PY" -m interscity.services.api_gateway --port "${GATEWAY_PORT:-8000}" --workers "${GATEWAY_WORKERS:-4}" $EXTRA_SSL
        ;;
    adaptor)
        exec "$PY" -m interscity.services.resource_adaptor --port "${ADAPTOR_PORT:-8001}"
        ;;
    cataloguer)
        exec "$PY" -m interscity.services.resource_cataloguer --port "${CATALOG_PORT:-8002}"
        ;;
    collector)
        exec "$PY" -m interscity.services.data_collector --port "${COLLECTOR_PORT:-8003}"
        ;;
    discoverer)
        exec "$PY" -m interscity.services.resource_discoverer --port "${DISCOVERER_PORT:-8004}"
        ;;
    actuator)
        exec "$PY" -m interscity.services.actuator_controller --port "${ACTUATOR_PORT:-8005}"
        ;;
    *)
        echo "Role inválido: $ROLE"
        exit 1
        ;;
esac
