# tests/test_c1000k_coordenador.py
"""
Testes automatizados do Coordenador Central C1000K e Barreira de Sincronização Temporal.
"""

import os
import time
import pytest
from fastapi.testclient import TestClient

from benchmark_c1000k.coordenador.app import app, gerenciador
from benchmark_c1000k.coordenador.models import (
    AgenteMetricas,
    AgenteRegistro,
    ConfiguracaoTeste,
    ModoTeste,
    StatusAgente,
    StatusTeste,
)


@pytest.fixture(autouse=True)
def reset_coordenador():
    """Reseta o estado do gerenciador antes de cada teste."""
    gerenciador.agentes.clear()
    gerenciador.metricas_agentes.clear()
    gerenciador.status_teste = StatusTeste.IDLE
    gerenciador.t0_planejado = 0.0
    gerenciador.config_atual = None
    gerenciador._latencias_amostra.clear()
    yield


def test_01_registro_agente():
    client = TestClient(app)
    payload = {
        "agente_id": "agente-01",
        "ip_origem": "127.0.0.1",
        "capacidade_max_conns": 50000,
        "linguagem": "python",
        "versao": "1.0.0",
    }
    resp = client.post("/api/agentes/registrar", json=payload)
    assert resp.status_code == 200
    data = resp.json()
    assert data["status"] == "registrado"
    assert data["agente"]["agente_id"] == "agente-01"
    assert "agente-01" in gerenciador.agentes


def test_02_heartbeat_e_clock_sync():
    client = TestClient(app)
    # Registra
    client.post("/api/agentes/registrar", json={
        "agente_id": "agente-sync",
        "ip_origem": "127.0.0.1",
        "capacidade_max_conns": 50000,
    })

    t0 = time.time()
    resp = client.post("/api/agentes/heartbeat", json={
        "agente_id": "agente-sync",
        "t_client_send": t0,
        "clock_offset_ms": 2.5,
        "rtt_ms": 1.2,
    })
    assert resp.status_code == 200
    data = resp.json()
    assert data["status"] == "ok"
    assert data["t_server_recv"] >= t0
    assert gerenciador.agentes["agente-sync"].clock_offset_ms == 2.5


def test_03_alocacao_proporcional_de_metas():
    # 3 agentes com capacidades diferentes: 20k, 30k, 50k (total 100k)
    gerenciador.registrar_agente(AgenteRegistro(agente_id="a1", ip_origem="127.0.0.1", capacidade_max_conns=20000))
    gerenciador.registrar_agente(AgenteRegistro(agente_id="a2", ip_origem="127.0.0.2", capacidade_max_conns=30000))
    gerenciador.registrar_agente(AgenteRegistro(agente_id="a3", ip_origem="127.0.0.3", capacidade_max_conns=50000))

    alocacoes = gerenciador.alocar_metas(total_meta=10000)
    assert alocacoes["a1"] == 2000
    assert alocacoes["a2"] == 3000
    assert alocacoes["a3"] == 5000
    assert sum(alocacoes.values()) == 10000


def test_04_preparar_e_disparar_t0():
    client = TestClient(app)
    client.post("/api/agentes/registrar", json={
        "agente_id": "agente-t0",
        "ip_origem": "127.0.0.1",
        "capacidade_max_conns": 50000,
    })

    # Preparação
    config = {
        "modo": "http1000k",
        "target_url": "http://localhost:8000",
        "total_meta": 5000,
    }
    resp_prep = client.post("/api/teste/preparar", json=config)
    assert resp_prep.status_code == 200
    data_prep = resp_prep.json()
    assert data_prep["status"] == "preparando"
    assert data_prep["meta_total"] == 5000

    # Disparo com antecedência de 2s
    t_agora = time.time()
    resp_disp = client.post("/api/teste/disparar", json={"antecedencia_segundos": 2.0})
    assert resp_disp.status_code == 200
    data_disp = resp_disp.json()
    assert data_disp["status"] == "executando"
    assert data_disp["t0_planejado"] >= t_agora + 1.8


def test_05_consolidacao_e_metricas():
    # Registra agentes e envia métricas parciais
    gerenciador.registrar_agente(AgenteRegistro(agente_id="ag1", ip_origem="127.0.0.1"))
    gerenciador.registrar_agente(AgenteRegistro(agente_id="ag2", ip_origem="127.0.0.2"))
    gerenciador.config_atual = ConfiguracaoTeste(modo=ModoTeste.HTTP1000K, total_meta=2000)
    gerenciador.t_inicio_coordenador = time.time() - 2.0

    m1 = AgenteMetricas(
        agente_id="ag1",
        timestamp=time.time(),
        conexoes_solicitadas=1000,
        conexoes_estabelecidas=1000,
        conexoes_perdidas=0,
        requisicoes_enviadas=1000,
        requisicoes_concluidas=1000,
        requisicoes_erro=5,
        latencias_amostra_ms=[10.0, 15.0, 20.0, 25.0],
        t_primeiro_envio=1000.050,
        t_ultimo_envio=1000.250,
    )
    m2 = AgenteMetricas(
        agente_id="ag2",
        timestamp=time.time(),
        conexoes_solicitadas=1000,
        conexoes_estabelecidas=995,
        conexoes_perdidas=5,
        requisicoes_enviadas=1000,
        requisicoes_concluidas=1000,
        requisicoes_erro=10,
        latencias_amostra_ms=[12.0, 18.0, 30.0, 50.0],
        t_primeiro_envio=1000.060,
        t_ultimo_envio=1000.310,
    )

    gerenciador.registrar_metricas_agente(m1)
    gerenciador.registrar_metricas_agente(m2)

    rel = gerenciador.consolidar_relatorio()
    assert rel.conexoes_estabelecidas_total == 1995
    assert rel.conexoes_perdidas_total == 5
    assert rel.requisicoes_concluidas_total == 2000
    assert rel.requisicoes_erro_total == 15
    assert rel.requisicoes_sucesso_total == 1985
    # Dispersão temporal: 1000.310 - 1000.050 = 0.260s = 260ms
    assert rel.dispersao_temporal_ms == 260.0
    assert rel.latencia_p50_ms > 0.0
    assert rel.latencia_max_ms == 50.0


def test_06_cancelar_teste():
    client = TestClient(app)
    # Registra agente e prepara teste
    client.post("/api/agentes/registrar", json={
        "agente_id": "ag-cancel-test",
        "ip_origem": "127.0.0.1",
        "capacidade_max_conns": 10000,
    })
    client.post("/api/teste/preparar", json={
        "modo": "c1000k_tcp",
        "target_url": "http://localhost:8000",
        "total_meta": 1000,
    })
    client.post("/api/teste/disparar", json={"antecedencia_segundos": 3.0})

    # Cancela o teste
    resp_canc = client.post("/api/teste/cancelar")
    assert resp_canc.status_code == 200
    dados = resp_canc.json()
    assert dados["status"] == "cancelado"

    # Status deve refletir cancelado
    resp_st = client.get("/api/teste/status")
    assert resp_st.status_code == 200
    st = resp_st.json()
    assert st["status"] == "cancelado"
    assert st["estado"] == "cancelado"
    assert st["t0_planejado"] == 0.0
