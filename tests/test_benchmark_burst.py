# tests/test_benchmark_burst.py
"""
Testes unitários e de integração para o Gerador de Carga e Modo Burst Simultâneo.
Valida:
1. ReservoirSampler (Amostragem probabilística de Vitter e Percentis P50, P95, P99)
2. BenchmarkMetrics (4 estágios do ciclo de vida, códigos HTTP, timeouts, erros de conexão)
3. LoadGenerator (Modo Burst com barreira asyncio.Event vs Modo Contínuo com Pool de Workers)
4. Cancelamento seguro do teste de carga
5. Endpoints de benchmark no monitor (/api/benchmark/iniciar, /api/benchmark/status, /api/benchmark/parar)
"""

import os
import sys
import asyncio
import pytest
from unittest.mock import patch, MagicMock

# Adicionar diretório raiz ao path
PROJETO_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJETO_DIR)

from benchmark.gerador import ReservoirSampler, BenchmarkMetrics, LoadGenerator
from visualizacao.monitor import create_app
from fastapi.testclient import TestClient

CSV_PATH = os.path.join(PROJETO_DIR, "data", "dataset.csv")
LB_URL = "http://localhost:8000"


class TestReservoirSampler:
    """Validação da amostragem em reservatório (Algoritmo R de Vitter) e cálculo de percentis."""

    def test_sampler_vazio(self):
        sampler = ReservoirSampler(capacity=100)
        pcts = sampler.percentiles()
        assert pcts["p50"] == 0.0
        assert pcts["p95"] == 0.0
        assert pcts["p99"] == 0.0

    def test_sampler_com_poucos_elementos(self):
        sampler = ReservoirSampler(capacity=100)
        valores = [10.0, 20.0, 30.0, 40.0, 50.0]
        for v in valores:
            sampler.add(v)

        assert sampler.count == 5
        pcts = sampler.percentiles()
        assert pcts["p50"] == pytest.approx(30.0, abs=1.0)
        assert pcts["p95"] == pytest.approx(50.0, abs=1.0)
        assert pcts["p99"] == pytest.approx(50.0, abs=1.0)

    def test_sampler_com_excesso_de_elementos(self):
        capacity = 50
        sampler = ReservoirSampler(capacity=capacity)
        # Inserir 1000 elementos sequenciais de 1 a 1000
        for i in range(1, 1001):
            sampler.add(float(i))

        assert sampler.count == 1000
        assert len(sampler.samples) == capacity

        pcts = sampler.percentiles()
        # O P50 de 1 a 1000 deve ficar estatisticamente em torno de 500
        assert 350 <= pcts["p50"] <= 650
        assert pcts["p95"] > pcts["p50"]


class TestBenchmarkMetrics:
    """Validação do coletor e calculador de métricas do benchmark."""

    def test_metricas_estagios_e_codigos(self):
        metrics = BenchmarkMetrics(total_agendadas=50, modo="burst")
        assert metrics.total_agendadas == 50
        assert metrics.iniciadas == 0
        assert metrics.concluidas == 0
        assert metrics.sucesso == 0

        # Registra início de 3 requisições
        metrics.registrar_inicio()
        metrics.registrar_inicio()
        metrics.registrar_inicio()
        assert metrics.iniciadas == 3

        # Registra respostas: 2 sucessos (200, 201), 1 erro 500
        metrics.registrar_conclusao(http_code=200, latencia_ms=15.0, server_id="server-01", med_id="1")
        metrics.registrar_conclusao(http_code=201, latencia_ms=25.0, server_id="server-02", med_id="2")
        metrics.registrar_conclusao(http_code=500, latencia_ms=100.0, server_id="server-03", med_id="1")

        assert metrics.concluidas == 3
        assert metrics.sucesso == 2
        assert metrics.status_codes["2xx"] == 2
        assert metrics.status_codes["5xx"] == 1
        assert metrics.contadores_servidores["server-01"] == 1
        assert metrics.contadores_servidores["server-02"] == 1
        assert metrics.contadores_servidores["server-03"] == 1
        assert metrics.contadores_medicos["1"] == 2
        assert metrics.contadores_medicos["2"] == 1

        # Registra timeout e erro de conexão
        metrics.registrar_conclusao(http_code=0, latencia_ms=5000.0, server_id="server-01", med_id="1", erro_tipo="timeout")
        metrics.registrar_conclusao(http_code=0, latencia_ms=0.0, server_id="server-04", med_id="3", erro_tipo="conexao")

        assert metrics.timeouts == 1
        assert metrics.erros_conexao == 1
        assert metrics.concluidas == 5

    def test_metricas_to_dict(self):
        metrics = BenchmarkMetrics(total_agendadas=10, modo="burst")
        metrics.registrar_inicio()
        metrics.registrar_conclusao(http_code=200, latencia_ms=10.0, server_id="server-01", med_id="1")

        d = metrics.to_dict()
        assert d["agendadas"] == 10
        assert d["iniciadas"] == 1
        assert d["concluidas"] == 1
        assert d["sucesso"] == 1
        assert "p50" in d
        assert "p95" in d
        assert "p99" in d
        assert "delta_despacho_ms" in d
        assert "status_codes" in d
        assert "rps" in d


class TestLoadGenerator:
    """Validação da lógica assíncrona do gerador de carga (Burst vs Contínuo)."""

    def test_burst_dispara_todas_as_requisicoes(self):
        """No modo Burst, todas as tarefas são agendadas e coordenadas por barreira T0."""
        async def run():
            generator = LoadGenerator(target_url="http://mock-lb:8000")
            chamadas_feitas = []

            async def fake_requisicao(client, req_id, tipo):
                chamadas_feitas.append(req_id)
                await asyncio.sleep(0.005)
                generator.metrics.registrar_inicio()
                generator.metrics.registrar_conclusao(
                    http_code=200,
                    latencia_ms=10.0,
                    server_id="server-01",
                    med_id="1"
                )
                return {
                    "req_id": req_id,
                    "http_code": 200,
                    "latencia_ms": 10.0,
                    "server_id": "server-01",
                    "med_id": "1",
                    "erro": False
                }

            with patch.object(generator, "_fazer_requisicao", side_effect=fake_requisicao):
                resultado = await generator.executar(
                    total=20,
                    modo="burst",
                    workers=5,
                    max_connections=50,
                    timeout=5.0,
                    tipo="envio"
                )

            assert resultado["agendadas"] == 20
            assert resultado["concluidas"] == 20
            assert resultado["sucesso"] == 20
            assert len(chamadas_feitas) == 20

        asyncio.run(run())

    def test_continuo_executa_via_worker_pool(self):
        """No modo Contínuo, as tarefas são processadas via worker pool."""
        async def run():
            generator = LoadGenerator(target_url="http://mock-lb:8000")
            chamadas_feitas = []

            async def fake_requisicao(client, req_id, tipo):
                chamadas_feitas.append(req_id)
                await asyncio.sleep(0.005)
                generator.metrics.registrar_inicio()
                generator.metrics.registrar_conclusao(
                    http_code=200,
                    latencia_ms=5.0,
                    server_id="server-02",
                    med_id="2"
                )
                return {
                    "req_id": req_id,
                    "http_code": 200,
                    "latencia_ms": 5.0,
                    "server_id": "server-02",
                    "med_id": "2",
                    "erro": False
                }

            with patch.object(generator, "_fazer_requisicao", side_effect=fake_requisicao):
                resultado = await generator.executar(
                    total=15,
                    modo="continuo",
                    workers=3,
                    max_connections=10,
                    timeout=5.0,
                    tipo="busca"
                )

            assert resultado["agendadas"] == 15
            assert resultado["concluidas"] == 15
            assert resultado["sucesso"] == 15
            assert len(chamadas_feitas) == 15

        asyncio.run(run())

    def test_cancelamento_seguro(self):
        """Ao chamar parar(), o gerador interrompe a execução com segurança."""
        async def run():
            generator = LoadGenerator(target_url="http://mock-lb:8000")

            async def fake_long_requisicao(client, req_id, tipo):
                await asyncio.sleep(0.04)
                generator.metrics.registrar_inicio()
                generator.metrics.registrar_conclusao(http_code=200, latencia_ms=40.0, server_id="server-01", med_id="1")
                return {"req_id": req_id, "http_code": 200, "latencia_ms": 40.0, "server_id": "server-01", "med_id": "1", "erro": False}

            with patch.object(generator, "_fazer_requisicao", side_effect=fake_long_requisicao):
                exec_task = asyncio.create_task(generator.executar(
                    total=500,
                    modo="continuo",
                    workers=2,
                    max_connections=10,
                    timeout=5.0
                ))
                await asyncio.sleep(0.07)
                generator.parar()
                resultado = await exec_task

            # Deve ter parado antes de completar as 500
            assert resultado["concluidas"] < 500

        asyncio.run(run())


class TestBenchmarkEndpoints:
    """Validação dos endpoints REST para o Benchmark e compatibilidade com Teste de Carga."""

    @pytest.fixture
    def client(self):
        app = create_app(CSV_PATH, LB_URL)
        with TestClient(app) as c:
            yield c

    def test_benchmark_status_endpoint(self, client):
        resp = client.get("/api/benchmark/status")
        assert resp.status_code == 200
        data = resp.json()
        assert "running" in data
        assert "total_enviadas" in data
        assert "total_alvo" in data
        assert "modo" in data

    def test_benchmark_iniciar_e_parar_endpoints(self, client):
        # Dispara endpoint /api/benchmark/iniciar
        resp = client.post("/api/benchmark/iniciar?total=50&modo=burst&workers=10&max_connections=50&timeout=5")
        assert resp.status_code == 200
        data = resp.json()
        assert data["status"] == "iniciado"
        assert data["total"] == 50
        assert data["modo"] == "burst"
        assert data["workers"] == 10

        # Para o teste
        resp_stop = client.post("/api/benchmark/parar")
        assert resp_stop.status_code == 200
        assert resp_stop.json()["status"] == "parado"

    def test_compatibilidade_teste_carga_iniciar(self, client):
        resp = client.post("/api/teste-carga/iniciar?total=25&tipo=busca&concurrency=5")
        assert resp.status_code == 200
        data = resp.json()
        assert data["status"] == "iniciado"
        assert data["total"] == 25

        # Para o teste
        client.post("/api/benchmark/parar")
