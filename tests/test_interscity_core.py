"""Testes funcionais e de integração dos microsserviços InterSCity com RabbitMQ real."""

import os
import subprocess
import sys
import tempfile
import time

import httpx
import pytest


@pytest.fixture(scope="module")
def interscity_cluster():
    import socket
    def _free_port():
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            return s.getsockname()[1]

    p_gw, p_adp, p_cat, p_col, p_dis, p_act = [_free_port() for _ in range(6)]
    tmpdir = tempfile.mkdtemp(prefix="interscity_test_")
    env = os.environ.copy()
    env["PYTHONPATH"] = os.getcwd()
    env["INTERSCITY_DB_DIR"] = tmpdir
    env["CATALOG_DB_PATH"] = os.path.join(tmpdir, "catalog.db")
    env["COLLECTOR_DB_PATH"] = os.path.join(tmpdir, "collector.db")
    env["ACTUATOR_DB_PATH"] = os.path.join(tmpdir, "actuator.db")
    env["CATALOG_URL"] = f"http://127.0.0.1:{p_cat}"
    env["COLLECTOR_URL"] = f"http://127.0.0.1:{p_col}"
    env["ADAPTOR_URL"] = f"http://127.0.0.1:{p_adp}"
    env["DISCOVERER_URL"] = f"http://127.0.0.1:{p_dis}"
    env["ACTUATOR_URL"] = f"http://127.0.0.1:{p_act}"
    env["ADAPTOR_BACKENDS"] = f"http://127.0.0.1:{p_adp}"
    env["COLLECTOR_BACKENDS"] = f"http://127.0.0.1:{p_col}"

    procs = [
        subprocess.Popen([sys.executable, "-m", "interscity.services.resource_cataloguer", "--port", str(p_cat), "--db-path", env["CATALOG_DB_PATH"]], env=env),
        subprocess.Popen([sys.executable, "-m", "interscity.services.data_collector", "--port", str(p_col), "--db-path", env["COLLECTOR_DB_PATH"]], env=env),
        subprocess.Popen([sys.executable, "-m", "interscity.services.resource_adaptor", "--port", str(p_adp), "--catalog-url", env["CATALOG_URL"]], env=env),
        subprocess.Popen([sys.executable, "-m", "interscity.services.resource_discoverer", "--port", str(p_dis), "--catalog-url", env["CATALOG_URL"], "--collector-url", env["COLLECTOR_URL"]], env=env),
        subprocess.Popen([sys.executable, "-m", "interscity.services.actuator_controller", "--port", str(p_act), "--db-path", env["ACTUATOR_DB_PATH"]], env=env),
        subprocess.Popen([sys.executable, "-m", "interscity.services.api_gateway", "--port", str(p_gw)], env=env),
    ]

    base = f"http://127.0.0.1:{p_gw}"
    for _ in range(40):
        try:
            r1 = httpx.get(f"http://127.0.0.1:{p_cat}/health", timeout=1.0)
            r2 = httpx.get(f"http://127.0.0.1:{p_col}/health", timeout=1.0)
            r3 = httpx.get(f"http://127.0.0.1:{p_adp}/health", timeout=1.0)
            r4 = httpx.get(f"{base}/health", timeout=1.0)
            if all(r.status_code == 200 for r in (r1, r2, r3, r4)):
                if r2.json().get("amqp_connected") and r3.json().get("amqp_connected"):
                    break
        except Exception:
            pass
        time.sleep(0.25)

    yield base

    for p in procs:
        p.terminate()
    for p in procs:
        p.wait(timeout=5)


def test_catalog_capabilities_and_resources(interscity_cluster):
    caps = httpx.get(f"{interscity_cluster}/catalog/capabilities", timeout=5.0)
    assert caps.status_code == 200
    names = [c["name"] for c in caps.json()["capabilities"]]
    assert "frequencia_cardiaca" in names
    assert "alarme_uti" in names

    res = httpx.post(
        f"{interscity_cluster}/adaptor/resources",
        json={
            "description": "Leito UTI-01 Monitor",
            "capabilities": ["frequencia_cardiaca", "spo2", "alarme_uti"],
            "status": "active",
            "lat": -2.53,
            "lon": -44.30,
            "metadata": {"setor": "UTI", "leito": "01"},
        },
        timeout=5.0,
    )
    assert res.status_code == 201
    uuid = res.json()["data"]["uuid"]

    fetched = httpx.get(f"{interscity_cluster}/catalog/resources/{uuid}", timeout=5.0)
    assert fetched.status_code == 200
    assert fetched.json()["data"]["description"] == "Leito UTI-01 Monitor"


def test_data_stream_end_to_end_and_discovery(interscity_cluster):
    res = httpx.post(
        f"{interscity_cluster}/adaptor/resources",
        json={
            "description": "Monitor Paciente Sintetico 9001",
            "capabilities": ["frequencia_cardiaca", "temperatura"],
            "status": "active",
        },
        timeout=5.0,
    )
    assert res.status_code == 201
    uuid = res.json()["data"]["uuid"]

    post_data = httpx.post(
        f"{interscity_cluster}/adaptor/resources/{uuid}/data",
        json={"data": {"frequencia_cardiaca": [{"value": 112, "timestamp": "2026-12-03T23:00:00Z"}]}},
        timeout=5.0,
    )
    assert post_data.status_code == 201

    # Aguardar consumo RabbitMQ + flush SQLite
    found = []
    for _ in range(20):
        r = httpx.get(f"{interscity_cluster}/collector/resources/{uuid}/data", timeout=5.0)
        if r.status_code == 200 and r.json()["resources"]:
            found = r.json()["resources"]
            break
        time.sleep(0.15)

    assert len(found) >= 1
    assert found[0]["value"] == 112.0

    disc = httpx.get(
        f"{interscity_cluster}/discovery/resources",
        params={"capability": "frequencia_cardiaca", "frequencia_cardiaca.gte": "100"},
        timeout=5.0,
    )
    assert disc.status_code == 200
    uuids = [item["uuid"] for item in disc.json()["resources"]]
    assert uuid in uuids


def test_hospital_compatibility_dados_and_actuator(interscity_cluster):
    payload = {
        "paciente_id": 7777,
        "frequencia_cardiaca": 95,
        "spo2": 98,
        "pressao_sistolica": 120,
        "pressao_diastolica": 80,
        "temperatura": 36.8,
        "deteccao_queda": "No",
        "doenca_prevista": "Normal",
        "precisao_dados": 99,
        "alerta_freq_cardiaca": "NORMAL",
        "alerta_spo2": "NORMAL",
        "alerta_pressao": "NORMAL",
        "alerta_temperatura": "NORMAL",
    }
    r = httpx.post(f"{interscity_cluster}/dados", json=payload, timeout=5.0)
    assert r.status_code == 200
    assert r.json()["paciente_id"] == 7777

    rows = []
    for _ in range(20):
        g = httpx.get(f"{interscity_cluster}/dados/7777", timeout=5.0)
        if g.status_code == 200:
            rows = g.json()
            break
        time.sleep(0.15)
    assert len(rows) >= 1
    assert rows[0]["frequencia_cardiaca"] == 95

    cmd = httpx.post(
        f"{interscity_cluster}/actuator/commands",
        json={"data": [{"uuid": r.json()["uuid"], "capabilities": {"alarme_uti": "ON"}}]},
        timeout=5.0,
    )
    assert cmd.status_code == 200
    cmd_id = cmd.json()["success"][0]["id"]

    status_ok = False
    for _ in range(20):
        cmds = httpx.get(f"{interscity_cluster}/actuator/commands", timeout=5.0).json()["commands"]
        match = [c for c in cmds if c["id"] == cmd_id]
        if match and match[0]["status"] == "processed":
            status_ok = True
            break
        time.sleep(0.15)
    assert status_ok
