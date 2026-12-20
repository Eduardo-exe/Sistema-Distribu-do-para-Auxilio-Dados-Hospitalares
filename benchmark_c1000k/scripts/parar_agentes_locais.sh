#!/bin/bash
# benchmark_c1000k/scripts/parar_agentes_locais.sh
# Encerra todos os agentes distribuídos em execução

echo "Parando todos os agentes de benchmark..."
pkill -f "benchmark_c1000k.agentes" 2>/dev/null || pkill -f "agente.py" 2>/dev/null || true
echo "✓ Todos os agentes de benchmark foram encerrados."
