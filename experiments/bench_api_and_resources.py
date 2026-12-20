"""Benchmarks reais de API REST, Gerenciamento de Recursos, Concorrência e Escalabilidade."""

import argparse
import asyncio
import os
import subprocess
import sys
import tempfile
import time
from typing import Dict, List, Tuple

import httpx

from experiments.common import (
    SystemResourceSampler,
    build_execution_record,
    save_execution_result,
)


def start_interscity_stack(num_adaptors: int = 1, base_port: int = 19000) -> Tuple[List[subprocess.Popen], str, str]:
    tmpdir = tempfile.mkdtemp(prefix="interscity_api_bench_")
    env = os.environ.copy()
    env["PYTHONPATH"] = os.getcwd()
    env["INTERSCITY_DB_DIR"] = tmpdir
    env["CATALOG_DB_PATH"] = os.path.join(tmpdir, "catalog.db")
    env["COLLECTOR_DB_PATH"] = os.path.join(tmpdir, "collector.db")
    env["ACTUATOR_DB_PATH"] = os.path.join(tmpdir, "actuator.db")

    cat_port = base_port + 2
    col_port = base_port + 3
    dis_port = base_port + 4
    act_port = base_port + 5
    gw_port = base_port

    env["CATALOG_URL"] = f"http://127.0.0.1:{cat_port}"
    env["COLLECTOR_URL"] = f"http://127.0.0.1:{col_port}"
    env["DISCOVERER_URL"] = f"http://127.0.0.1:{dis_port}"
    env["ACTUATOR_URL"] = f"http://127.0.0.1:{act_port}"

    adaptor_ports = [base_port + 10 + i for i in range(num_adaptors)]
    adaptor_urls = [f"http://127.0.0.1:{p}" for p in adaptor_ports]
    env["ADAPTOR_BACKENDS"] = ",".join(adaptor_urls)
    env["COLLECTOR_BACKENDS"] = env["COLLECTOR_URL"]

    procs = [
        subprocess.Popen([sys.executable, "-m", "interscity.services.resource_cataloguer", "--port", str(cat_port), "--db-path", env["CATALOG_DB_PATH"]], env=env, start_new_session=True),
        subprocess.Popen([sys.executable, "-m", "interscity.services.data_collector", "--port", str(col_port), "--db-path", env["COLLECTOR_DB_PATH"]], env=env, start_new_session=True),
        subprocess.Popen([sys.executable, "-m", "interscity.services.resource_discoverer", "--port", str(dis_port), "--catalog-url", env["CATALOG_URL"], "--collector-url", env["COLLECTOR_URL"]], env=env, start_new_session=True),
        subprocess.Popen([sys.executable, "-m", "interscity.services.actuator_controller", "--port", str(act_port), "--db-path", env["ACTUATOR_DB_PATH"]], env=env, start_new_session=True),
    ]
    for p in adaptor_ports:
        procs.append(subprocess.Popen([sys.executable, "-m", "interscity.services.resource_adaptor", "--port", str(p), "--catalog-url", env["CATALOG_URL"]], env=env, start_new_session=True))
    procs.append(subprocess.Popen([sys.executable, "-m", "interscity.services.api_gateway", "--port", str(gw_port), "--adaptor-backends", env["ADAPTOR_BACKENDS"]], env=env, start_new_session=True))

    gw_url = f"http://127.0.0.1:{gw_port}"
    for _ in range(50):
        try:
            r = httpx.get(f"{gw_url}/health", timeout=1.0)
            r2 = httpx.get(f"{env['COLLECTOR_URL']}/health", timeout=1.0)
            r3 = httpx.get(f"{env['CATALOG_URL']}/health", timeout=1.0)
            if r.status_code == 200 and r2.status_code == 200 and r3.status_code == 200:
                break
        except Exception:
            pass
        time.sleep(0.2)
    return procs, gw_url, tmpdir


def stop_stack(procs: List[subprocess.Popen]) -> None:
    import signal
    for p in procs:
        try:
            os.killpg(os.getpgid(p.pid), signal.SIGTERM)
        except Exception:
            p.terminate()
    for p in procs:
        try:
            p.wait(timeout=3)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(os.getpgid(p.pid), signal.SIGKILL)
            except Exception:
                p.kill()


async def run_http_load(
    base_url: str,
    category: str,
    scenario: str,
    volume: int,
    concurrency: int,
    mode: str = "mixed",
    extra_meta: Dict | None = None,
) -> Dict:
    sampler = SystemResourceSampler(interval_s=0.5)
    sampler.start()

    limits = httpx.Limits(max_connections=max(concurrency + 50, 200), max_keepalive_connections=min(concurrency, 400))
    async with httpx.AsyncClient(base_url=base_url, timeout=20.0, limits=limits) as client:
        # Registrar 1 recurso base para endpoints de dados/descoberta
        reg = await client.post("/adaptor/resources", json={"description": "Monitor UTI Bench", "capabilities": ["frequencia_cardiaca", "spo2"], "status": "active"})
        res_uuid = reg.json()["data"]["uuid"]
        await client.post(f"/adaptor/resources/{res_uuid}/data", json={"data": {"frequencia_cardiaca": [{"value": 92, "timestamp": "2026-12-03T23:00:00Z"}]}})
        await asyncio.sleep(0.3)

        payload_dados = {
            "paciente_id": 1001,
            "frequencia_cardiaca": 92,
            "spo2": 97,
            "pressao_sistolica": 120,
            "pressao_diastolica": 80,
            "temperatura": 36.7,
            "deteccao_queda": "No",
            "doenca_prevista": "Normal",
            "precisao_dados": 98,
            "alerta_freq_cardiaca": "NORMAL",
            "alerta_spo2": "NORMAL",
            "alerta_pressao": "NORMAL",
            "alerta_temperatura": "NORMAL",
        }
        stream_body = {"data": {"frequencia_cardiaca": [{"value": 95, "timestamp": "2026-12-03T23:00:00Z"}]}}

        sem = asyncio.Semaphore(concurrency)
        success_ops = 0
        failed_ops = 0
        timeouts = 0
        latencies_ms: List[float] = []
        sample_stride = max(1, volume // 5000)

        t0 = time.perf_counter()

        async def _worker(worker_id: int, count: int) -> None:
            nonlocal success_ops, failed_ops, timeouts
            for i in range(count):
                async with sem:
                    op_t0 = time.perf_counter()
                    try:
                        if mode == "post_dados":
                            r = await client.post("/dados", json=payload_dados)
                        elif mode == "post_stream":
                            r = await client.post(f"/adaptor/resources/{res_uuid}/data", json=stream_body)
                        elif mode == "get_collector":
                            r = await client.get(f"/collector/resources/{res_uuid}/data?limit=10")
                        elif mode == "resources_crud":
                            op = i % 4
                            if op == 0:
                                r = await client.get("/catalog/resources?limit=20")
                            elif op == 1:
                                r = await client.get("/discovery/resources?capability=frequencia_cardiaca&limit=20")
                            elif op == 2:
                                r = await client.put(f"/catalog/resources/{res_uuid}", json={"status": "active"})
                            else:
                                r = await client.get(f"/catalog/resources/{res_uuid}")
                        else:
                            # mixed API REST: POST, GET collector, GET catalog, GET discovery
                            op = i % 4
                            if op == 0:
                                r = await client.post(f"/adaptor/resources/{res_uuid}/data", json=stream_body)
                            elif op == 1:
                                r = await client.get(f"/collector/resources/{res_uuid}/data?limit=5")
                            elif op == 2:
                                r = await client.get("/catalog/resources?limit=10")
                            else:
                                r = await client.get("/discovery/resources?capability=frequencia_cardiaca&limit=10")

                        if 200 <= r.status_code < 300:
                            success_ops += 1
                        else:
                            failed_ops += 1
                    except httpx.TimeoutException:
                        timeouts += 1
                        failed_ops += 1
                    except Exception:
                        failed_ops += 1

                    if i % sample_stride == 0:
                        latencies_ms.append((time.perf_counter() - op_t0) * 1000.0)

        per_w = volume // concurrency
        rem = volume % concurrency
        tasks = [
            asyncio.create_task(_worker(w, per_w + (1 if w < rem else 0)))
            for w in range(concurrency)
        ]
        await asyncio.gather(*tasks)
        duration_s = time.perf_counter() - t0

    sys_stats = sampler.stop()
    extra = {"mode": mode, "timeouts": timeouts, **(extra_meta or {})}
    record = build_execution_record(
        category=category,
        scenario=scenario,
        planned_ops=volume,
        executed_ops=success_ops + failed_ops,
        success_ops=success_ops,
        failed_ops=failed_ops,
        duration_s=duration_s,
        concurrency=concurrency,
        latencies_ms=latencies_ms,
        sys_stats=sys_stats,
        extra=extra,
    )
    save_execution_result(record, raw_rows=sys_stats.get("samples"))
    return record


async def run_all_api_concurrency_scalability() -> List[Dict]:
    results: List[Dict] = []

    # 1) Testes progressivos de API REST (>1M requisições acumuladas)
    procs, gw_url, _ = start_interscity_stack(num_adaptors=2, base_port=19000)
    try:
        for vol in (10_000, 50_000, 100_000, 250_000, 500_000):
            print(f"[API] Executando volume={vol:,} (concurrency=100)...")
            r = await run_http_load(gw_url, "api", f"progressive_v{vol}", vol, concurrency=100, mode="mixed")
            print(f"  -> {r['throughput_ops_s']:.0f} req/s | ok={r['success_ops']:,} | err={r['failed_ops']} | p99={r['latency_ms']['p99']:.2f}ms")
            results.append(r)

        # 2) Gerenciamento de recursos (CRUD + descoberta)
        for vol in (10_000, 50_000, 100_000, 250_000):
            print(f"[Resources] Executando volume={vol:,}...")
            r = await run_http_load(gw_url, "resources", f"crud_discovery_v{vol}", vol, concurrency=100, mode="resources_crud")
            print(f"  -> {r['throughput_ops_s']:.0f} ops/s | ok={r['success_ops']:,}")
            results.append(r)

        # 3) Concorrência (1 a 2000 usuários virtuais)
        for conc in (1, 5, 10, 25, 50, 100, 250, 500, 1000, 2000):
            vol = max(5_000, conc * 20)
            print(f"[Concurrency] Executando conc={conc} (vol={vol:,})...")
            r = await run_http_load(gw_url, "concurrency", f"vu_{conc}", vol, concurrency=conc, mode="post_stream")
            print(f"  -> {r['throughput_ops_s']:.0f} req/s | p95={r['latency_ms']['p95']:.2f}ms | err={r['failed_ops']}")
            results.append(r)
    finally:
        stop_stack(procs)

    # 4) Escalabilidade horizontal (1, 2, 3, 4 instâncias de Resource Adaptor)
    for instances in (1, 2, 3, 4):
        procs_s, gw_s, _ = start_interscity_stack(num_adaptors=instances, base_port=19100 + instances * 20)
        try:
            print(f"[Scalability] Executando instances={instances} (vol=50,000, conc=100)...")
            r = await run_http_load(
                gw_s,
                "scalability",
                f"adaptor_instances_{instances}",
                50_000,
                concurrency=100,
                mode="post_dados",
                extra_meta={"instances": instances},
            )
            print(f"  -> {r['throughput_ops_s']:.0f} req/s | p99={r['latency_ms']['p99']:.2f}ms")
            results.append(r)
        finally:
            stop_stack(procs_s)

    return results


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--quick", action="store_true")
    args = parser.parse_args()
    asyncio.run(run_all_api_concurrency_scalability())
