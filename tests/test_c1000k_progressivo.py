# tests/test_c1000k_progressivo.py
"""
Testes de validação progressiva (C1K até C100K) para a infraestrutura C1000K.
Valida o ciclo completo: Registro -> Heartbeat Sync -> Barreira T0 -> Disparo -> Relatório.
"""

import asyncio
import time
import pytest
import httpx
from fastapi.testclient import TestClient

from benchmark_c1000k.coordenador.app import app, gerenciador
from benchmark_c1000k.coordenador.models import (
    AgenteMetricas,
    AgenteRegistro,
    ConfiguracaoTeste,
    ModoTeste,
)


@pytest.fixture(autouse=True)
def reset_coordenador():
    gerenciador.agentes.clear()
    gerenciador.metricas_agentes.clear()
    gerenciador.t0_planejado = 0.0
    yield


def test_cenario_c1k_coordenado_multidisparador():
    """Valida o cenário C1K (1.000 requisições) com 2 agentes simulados concorrentes."""
    client = TestClient(app)

    # 1. Registro de 2 agentes distribuídos
    r1 = client.post("/api/agentes/registrar", json={
        "agente_id": "agente-node-01",
        "ip_origem": "127.0.0.1",
        "capacidade_max_conns": 50000,
    })
    r2 = client.post("/api/agentes/registrar", json={
        "agente_id": "agente-node-02",
        "ip_origem": "127.0.0.2",
        "capacidade_max_conns": 50000,
    })
    assert r1.status_code == 200
    assert r2.status_code == 200

    # 2. Preparação do teste C1K (1.000 requisições totais)
    prep = client.post("/api/teste/preparar", json={
        "modo": "http1000k",
        "target_url": "http://localhost:8000",
        "total_meta": 1000,
    })
    assert prep.status_code == 200
    dados_prep = prep.json()
    assert dados_prep["meta_total"] == 1000
    # Cada agente deve receber exatamente 500 de cota
    assert dados_prep["alocacoes"]["agente-node-01"] == 500
    assert dados_prep["alocacoes"]["agente-node-02"] == 500

    # 3. Disparo coordenado na barreira de tempo T0
    t_agora = time.time()
    disp = client.post("/api/teste/disparar", json={"antecedencia_segundos": 2.0})
    assert disp.status_code == 200
    dados_disp = disp.json()
    t0_global = dados_disp["t0_planejado"]
    assert t0_global > t_agora

    # 4. Agentes enviam métricas após o disparo
    m1 = AgenteMetricas(
        agente_id="agente-node-01",
        timestamp=time.time(),
        conexoes_solicitadas=500,
        conexoes_estabelecidas=500,
        conexoes_perdidas=0,
        requisicoes_enviadas=500,
        requisicoes_concluidas=500,
        requisicoes_erro=0,
        latencias_amostra_ms=[8.5, 9.2, 11.0, 14.5],
        t_primeiro_envio=t0_global + 0.002,
        t_ultimo_envio=t0_global + 0.120,
    )
    m2 = AgenteMetricas(
        agente_id="agente-node-02",
        timestamp=time.time(),
        conexoes_solicitadas=500,
        conexoes_estabelecidas=500,
        conexoes_perdidas=0,
        requisicoes_enviadas=500,
        requisicoes_concluidas=500,
        requisicoes_erro=0,
        latencias_amostra_ms=[9.0, 10.1, 12.5, 15.0],
        t_primeiro_envio=t0_global + 0.003,
        t_ultimo_envio=t0_global + 0.125,
    )

    client.post("/api/teste/metricas", json=m1.model_dump())
    client.post("/api/teste/metricas", json=m2.model_dump())

    # 5. Finalização e consolidação
    fin = client.post("/api/teste/finalizar")
    assert fin.status_code == 200
    rel = fin.json()

    assert rel["total_meta"] == 1000
    assert rel["agentes_ativos"] == 2
    assert rel["requisicoes_concluidas_total"] == 1000
    assert rel["requisicoes_sucesso_total"] == 1000
    assert rel["requisicoes_erro_total"] == 0
    # Dispersão real: max(1000.125) - min(1000.002) = 123ms
    assert rel["dispersao_temporal_ms"] == pytest.approx(123.0, abs=2.0)
    assert rel["latencia_p50_ms"] > 0
    assert "arquivos_gerados" in rel
