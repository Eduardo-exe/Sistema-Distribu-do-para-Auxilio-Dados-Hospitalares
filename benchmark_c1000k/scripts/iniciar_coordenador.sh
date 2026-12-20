#!/bin/bash
# benchmark_c1000k/scripts/iniciar_coordenador.sh
# Inicia o Coordenador Central C1000K na porta 8900

DIR_PROJETO="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$DIR_PROJETO"

if [ -f "venv/bin/activate" ]; then
    source venv/bin/activate
fi

PORTA=${1:-8900}
echo "============================================================"
echo "🚀 INICIANDO COORDENADOR CENTRAL C1000K NA PORTA $PORTA..."
echo "============================================================"

export PYTHONPATH="$DIR_PROJETO:$PYTHONPATH"
exec python -m uvicorn benchmark_c1000k.coordenador.app:app --host 0.0.0.0 --port "$PORTA" --log-level info
