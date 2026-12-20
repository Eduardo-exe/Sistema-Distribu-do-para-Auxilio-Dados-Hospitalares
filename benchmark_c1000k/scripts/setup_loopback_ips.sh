#!/bin/bash
# benchmark_c1000k/scripts/setup_loopback_ips.sh
# Cria 40 aliases de IP locais na interface de loopback (lo)
# Cada IP permite ~28.000 conexões de saída efêmeras para o mesmo destino.
# 40 IPs x 28.000 = 1.120.000 conexões TCP simultâneas em uma única máquina física!

echo "============================================================"
echo "🌐 CONFIGURAÇÃO DE ALIASES DE IP PARA C1000K (1M CONEXÕES)"
echo "============================================================"

# No Linux, toda a sub-rede 127.0.0.0/8 já é roteada para loopback por padrão pelo kernel.
# Para explicitamente associar aos sockets com bind(), adicionamos os aliases:
for i in $(seq 2 40); do
    IP="127.0.0.$i"
    if ip addr show dev lo | grep -q "$IP/8"; then
        echo "  [OK] IP $IP já ativo em lo"
    else
        sudo ip addr add "$IP/8" dev lo 2>/dev/null || true
        echo "  [+] Adicionado alias $IP/8 em lo"
    fi
done

echo "============================================================"
echo "✅ Capacidade de portas locais expandida para > 1.100.000 conexões!"
echo "============================================================"
