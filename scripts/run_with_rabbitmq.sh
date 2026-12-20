#!/usr/bin/env bash
set -euo pipefail

export PATH="/tmp/rabbit_env/bin:$PATH"
RUN_ID="${$}_${RANDOM}"
export HOME=/tmp/rabbitmq
export ERL_EPMD_ADDRESS=127.0.0.1
export ERL_EPMD_PORT="$((14400 + (RANDOM % 5000)))"
export RABBITMQ_NODE_PORT="$((16000 + (RANDOM % 3000)))"
export RABBITMQ_DIST_PORT="$((26000 + (RANDOM % 3000)))"
export RABBITMQ_NODE_IP_ADDRESS=127.0.0.1
export RABBITMQ_MNESIA_BASE="/tmp/rabbitmq/mnesia_${RUN_ID}"
export RABBITMQ_LOG_BASE="/tmp/rabbitmq/log_${RUN_ID}"
export RABBITMQ_PID_FILE="/tmp/rabbitmq/rabbit_${RUN_ID}.pid"
export RABBITMQ_NODENAME="rabbit_${RUN_ID}@localhost"
export RABBITMQ_PORT="$RABBITMQ_NODE_PORT"
export RABBITMQ_URL="amqp://guest:guest@127.0.0.1:${RABBITMQ_NODE_PORT}/"
export PYTHONPATH="$(pwd)"

mkdir -p "$RABBITMQ_MNESIA_BASE" "$RABBITMQ_LOG_BASE"
epmd -port "$ERL_EPMD_PORT" -daemon

cleanup() {
    if [ -f "$RABBITMQ_PID_FILE" ]; then
        kill -TERM "$(cat "$RABBITMQ_PID_FILE" 2>/dev/null)" >/dev/null 2>&1 || true
    fi
    epmd -port "$ERL_EPMD_PORT" -kill >/dev/null 2>&1 || true
    rm -rf "$RABBITMQ_MNESIA_BASE" "$RABBITMQ_LOG_BASE" "$RABBITMQ_PID_FILE"
}
trap cleanup EXIT

rabbitmq-server -detached

READY=0
for i in $(seq 1 60); do
    if ./venv/bin/python -c "import socket; s=socket.create_connection(('127.0.0.1', ${RABBITMQ_NODE_PORT}), 1); s.close()" 2>/dev/null; then
        READY=1
        break
    fi
    sleep 0.5
done

if [ "$READY" -ne 1 ]; then
    echo "ERRO: RabbitMQ não respondeu na porta ${RABBITMQ_NODE_PORT}"
    exit 1
fi

"$@"
