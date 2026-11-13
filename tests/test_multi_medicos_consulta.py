# tests/test_multi_medicos_consulta.py
"""
Testes unitários e de integração para Múltiplos Médicos (Produtores)
e Consulta Distribuída de Prontuários (Read Path).
"""

import csv
import os
import sys

# Adicionar diretório raiz ao path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import pytest
from fastapi.testclient import TestClient
from visualizacao.monitor import create_app, MonitorState
from client.multi_medicos import MEDICOS_CONFIG

PROJETO_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA_DIR = os.path.join(PROJETO_DIR, "data")
CSV_PATH = os.path.join(DATA_DIR, "dataset.csv")
LB_URL = "http://localhost:8000"


class TestDatasetsMultiMedicos:
    """Validação da integridade dos 3 datasets especializados."""

    def test_existencia_dos_tres_datasets(self):
        for k, cfg in MEDICOS_CONFIG.items():
            caminho = cfg["csv"]
            assert os.path.exists(caminho), f"Dataset do médico {cfg['nome']} não encontrado: {caminho}"

    def test_quantidade_linhas_dos_datasets(self):
        for k, cfg in MEDICOS_CONFIG.items():
            caminho = cfg["csv"]
            with open(caminho, "r", encoding="utf-8") as f:
                reader = csv.reader(f)
                linhas = list(reader)
                # Header + 20.000 ou 1.000.000 registros (escala 3M)
                assert len(linhas) in (20001, 1000001), f"{cfg['nome']} esperava 20001 ou 1000001 linhas, obteve {len(linhas)}"

    def test_compatibilidade_cabecalho_com_dataset_original(self):
        with open(CSV_PATH, "r", encoding="utf-8") as f:
            header_orig = next(csv.reader(f))

        for k, cfg in MEDICOS_CONFIG.items():
            with open(cfg["csv"], "r", encoding="utf-8") as f:
                header_med = next(csv.reader(f))
                assert header_med == header_orig, f"Cabeçalho divergente em {cfg['nome']}"


class TestMonitorMultiMedicosEConsulta:
    """Testes dos endpoints e estado de múltiplos médicos e consulta no monitor."""

    @pytest.fixture
    def app_client(self):
        app = create_app(CSV_PATH, LB_URL)
        with TestClient(app) as client:
            yield client

    def test_alternar_medico_no_monitor_state(self):
        state = MonitorState(CSV_PATH, LB_URL)
        assert len(state.records) > 0

        # Selecionar Dr. Carlos (UTI)
        state.set_medico("1")
        assert state.medico_ativo == "1"
        assert len(state.records) in (20000, 1000000)
        assert state.records[0]["medico"] == "Dr. Carlos (UTI)"

        # Selecionar Dra. Beatriz (Emergência)
        state.set_medico("2")
        assert state.medico_ativo == "2"
        assert len(state.records) in (20000, 1000000)
        assert state.records[0]["medico"] == "Dra. Beatriz (Emergência)"

        # Selecionar Dr. Lucas (Enfermaria)
        state.set_medico("3")
        assert state.medico_ativo == "3"
        assert len(state.records) in (20000, 1000000)
        assert state.records[0]["medico"] == "Dr. Lucas (Enfermaria)"

    def test_endpoint_selecionar_medico(self, app_client):
        resp = app_client.post("/api/medico/selecionar", json={"medico": "2"})
        assert resp.status_code == 200
        data = resp.json()
        assert data["status"] == "ok"
        assert data["medico"] == "2"
        assert "Dra. Beatriz" in data["nome"]
        assert data["total"] == 20000

    def test_html_contem_controles_de_medico_e_consulta(self, app_client):
        resp = app_client.get("/")
        assert resp.status_code == 200
        html = resp.text
        assert "btn-consulta-prontuario" in html
        assert "sel-medico" in html
        assert "modal-consulta" in html
        assert "Dr. Carlos" in html
        assert "Dra. Beatriz" in html
        assert "Dr. Lucas" in html
        # Verificação dos 3 datasets e médicos individuais no SVG
        assert "node-csv-1" in html
        assert "node-csv-2" in html
        assert "node-csv-3" in html
        assert "node-medico-1" in html
        assert "node-medico-2" in html
        assert "node-medico-3" in html
        # Verificação dos dois fluxos explícitos (Write e Read Path)
        assert "btn-envio" in html
        assert "btn-busca" in html
        assert "WRITE PATH" in html
        assert "READ PATH" in html
        assert "pipe-write-m1" in html
        assert "pipe-read-m1" in html

    def test_endpoints_busca_continua_e_status(self, app_client):
        # Status inicial de busca
        resp = app_client.get("/api/busca/status")
        assert resp.status_code == 200
        data = resp.json()
        assert data["running"] is False
        assert "contadores" in data

        # Iniciar busca
        resp_ini = app_client.post("/api/busca/iniciar?intervalo=1.5")
        assert resp_ini.status_code == 200
        assert resp_ini.json()["status"] == "iniciado"

        # Status após iniciar
        resp_st = app_client.get("/api/busca/status")
        assert resp_st.json()["running"] is True

        # Pausar busca
        resp_pause = app_client.post("/api/busca/pausar")
        assert resp_pause.status_code == 200
        assert resp_pause.json()["status"] == "pausado"

    def test_modal_consulta_posicionado_antes_do_script(self, app_client):
        """Verifica se o modal-consulta está no DOM antes do script para permitir manipulação correta."""
        resp = app_client.get("/")
        assert resp.status_code == 200
        html = resp.text
        pos_modal = html.find('id="modal-consulta"')
        pos_script = html.find('<script>')
        assert pos_modal != -1, "modal-consulta não encontrado no HTML"
        assert pos_script != -1, "tag <script> não encontrada no HTML"
        assert pos_modal < pos_script, "modal-consulta deve estar antes de <script> no DOM"
        assert "abrirModalConsulta" in html
        assert "fecharModalConsulta" in html
        assert "classList.add('active')" in html

    def test_executar_sh_modo_cliente_padrao_desativado(self):
        """Garante que executar.sh inicia em modo manual com zero tráfego automático."""
        caminho_sh = os.path.join(PROJETO_DIR, "executar.sh")
        with open(caminho_sh, "r", encoding="utf-8") as f:
            conteudo = f.read()
        assert "MODO_CLIENTE=false" in conteudo, "executar.sh deve ter MODO_CLIENTE=false por padrão"
        assert "--com-cliente" in conteudo, "executar.sh deve suportar flag opcional --com-cliente"

    def test_teste_carga_busca_medicos_e_elementos_visuais(self, app_client):
        """Verifica se o teste de carga suporta modo de busca multi-médicos e elementos visuais organizados."""
        resp = app_client.get("/")
        assert resp.status_code == 200
        html = resp.text
        # Badges limpos dos dois fluxos
        assert "badge-flx-write" in html
        assert "badge-flx-read" in html
        assert "toggleFiltroFluxo" in html
        # Modo de carga e métricas por médico
        assert "tc-mode-busca" in html
        assert "tc-mode-envio" in html
        assert "tc-medicos-section" in html
        assert "tc-med-1-count" in html
        assert "tc-med-2-count" in html
        assert "tc-med-3-count" in html

        # Teste do endpoint com tipo busca
        resp_st = app_client.get("/api/teste-carga/status")
        assert resp_st.status_code == 200
        data = resp_st.json()
        assert "contadores_medicos" in data
        assert "tipo" in data



