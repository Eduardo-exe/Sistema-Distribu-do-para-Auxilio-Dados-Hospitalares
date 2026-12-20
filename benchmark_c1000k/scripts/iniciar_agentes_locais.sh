#!/bin/bash
# benchmark_c1000k/scripts/iniciar_agentes_locais.sh
# Inicia N agentes distribuídos em segundo plano em uma única chamada.
# Uso: bash benchmark_c1000k/scripts/iniciar_agentes_locais.sh [QUANTIDADE] [MODO]
# Exemplo: bash benchmark_c1000k/scripts/iniciar_agentes_locais.sh 4 http1000k

DIR_PROJETO="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$DIR_PROJETO"

if [ -f "venv/bin/activate" ]; then
    source venv/bin/activate
fi

QTD=${1:-2}
MODO=${2:-http1000k}
COORDENADOR="http://localhost:8900"

echo "============================================================"
echo "🚀 INICIANDO $QTD AGENTES DISTRIBUÍDOS (MODO: $MODO)..."
echo "============================================================"

mkdir -p "$DIR_PROJETO/logs"
export PYTHONPATH="$DIR_PROJETO:$PYTHONPATH"

for i in $(seq 1 $QTD); do
    IP="127.0.0.$i"
    AGENTE_ID="agente-node-$(printf "%02d" $i)"
    LOG_FILE="logs/${AGENTE_ID}.log"

    python benchmark_c1000k/agentes/python_async/agente.py \
        --coordenador "$COORDENADOR" \
        --id "$AGENTE_ID" \
        --ip "$IP" \
        --modo "$MODO" > "$LOG_FILE" 2>&1 &
    
    PID=$!
    echo "  [+] $AGENTE_ID iniciado com PID $PID (IP $IP) -> $LOG_FILE"
done

echo "============================================================"
echo "✅ $QTD agentes estão rodando em segundo plano!"
echo "👉 Abra http://localhost:5000 e clique em '🌐 C1000K Distribuído' para vê-los."
echo "👉 Para encerrar os agentes a qualquer momento: bash benchmark_c1000k/scripts/parar_agentes_locais.sh"
echo "============================================================"
