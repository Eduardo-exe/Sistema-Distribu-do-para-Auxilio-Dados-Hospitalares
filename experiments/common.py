"""Utilitários comuns de coleta, métricas de sistema, metadados e persistência de resultados."""

import csv
import json
import os
import platform
import subprocess
import threading
import time
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

import psutil


def get_git_commit() -> str:
    try:
        return subprocess.check_output(["git", "rev-parse", "--short", "HEAD"], text=True).strip()
    except Exception:
        return "unknown"


def compute_percentiles(values: List[float]) -> Dict[str, float]:
    if not values:
        return {"avg": 0.0, "min": 0.0, "max": 0.0, "p50": 0.0, "p90": 0.0, "p95": 0.0, "p99": 0.0, "p99_9": 0.0}
    s = sorted(values)
    n = len(s)
    return {
        "avg": round(sum(s) / n, 4),
        "min": round(s[0], 4),
        "max": round(s[-1], 4),
        "p50": round(s[int(0.50 * (n - 1))], 4),
        "p90": round(s[int(0.90 * (n - 1))], 4),
        "p95": round(s[int(0.95 * (n - 1))], 4),
        "p99": round(s[int(0.99 * (n - 1))], 4),
        "p99_9": round(s[int(0.999 * (n - 1))], 4),
    }


class SystemResourceSampler:
    """Amostra CPU, RAM, disco e rede do sistema durante um experimento."""

    def __init__(self, interval_s: float = 0.5):
        self.interval_s = interval_s
        self.samples: List[Dict[str, Any]] = []
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._t0 = 0.0

    def start(self) -> None:
        self._t0 = time.time()
        psutil.cpu_percent(interval=None)
        self._stop.clear()
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def _run(self) -> None:
        while not self._stop.is_set():
            vm = psutil.virtual_memory()
            self.samples.append({
                "elapsed_s": round(time.time() - self._t0, 2),
                "cpu_percent": psutil.cpu_percent(interval=None),
                "ram_used_mb": round(vm.used / (1024 * 1024), 2),
                "ram_percent": vm.percent,
            })
            self._stop.wait(self.interval_s)

    def stop(self) -> Dict[str, Any]:
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=2.0)
        if not self.samples:
            return {"cpu_avg": 0.0, "cpu_max": 0.0, "ram_avg_mb": 0.0, "ram_max_mb": 0.0, "samples": []}
        cpus = [s["cpu_percent"] for s in self.samples]
        rams = [s["ram_used_mb"] for s in self.samples]
        return {
            "cpu_avg": round(sum(cpus) / len(cpus), 2),
            "cpu_max": round(max(cpus), 2),
            "ram_avg_mb": round(sum(rams) / len(rams), 2),
            "ram_max_mb": round(max(rams), 2),
            "samples": self.samples,
        }


def build_execution_record(
    category: str,
    scenario: str,
    planned_ops: int,
    executed_ops: int,
    success_ops: int,
    failed_ops: int,
    duration_s: float,
    concurrency: int,
    latencies_ms: List[float],
    sys_stats: Dict[str, Any],
    extra: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    now = datetime.now(timezone.utc)
    exec_id = f"{category}_{scenario}_{now.strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:6]}"
    not_executed = max(0, planned_ops - executed_ops)
    throughput = executed_ops / max(duration_s, 0.0001)
    error_rate = (failed_ops / executed_ops * 100.0) if executed_ops > 0 else 0.0
    lat_stats = compute_percentiles(latencies_ms)

    return {
        "execution_id": exec_id,
        "timestamp_utc": now.isoformat(),
        "git_commit": get_git_commit(),
        "interscity_version": "v0.2.1",
        "rabbitmq_version": "4.4.0",
        "python_version": platform.python_version(),
        "hardware": {
            "cpu_cores": psutil.cpu_count(logical=True),
            "ram_total_gb": round(psutil.virtual_memory().total / (1024 ** 3), 2),
        },
        "category": category,
        "scenario": scenario,
        "concurrency": concurrency,
        "planned_ops": planned_ops,
        "executed_ops": executed_ops,
        "not_executed_ops": not_executed,
        "success_ops": success_ops,
        "failed_ops": failed_ops,
        "balance_valid": (planned_ops == executed_ops + not_executed) and (executed_ops == success_ops + failed_ops),
        "duration_s": round(duration_s, 4),
        "throughput_ops_s": round(throughput, 2),
        "error_rate_pct": round(error_rate, 4),
        "latency_ms": lat_stats,
        "resources": {
            "cpu_avg_pct": sys_stats.get("cpu_avg", 0.0),
            "cpu_max_pct": sys_stats.get("cpu_max", 0.0),
            "ram_avg_mb": sys_stats.get("ram_avg_mb", 0.0),
            "ram_max_mb": sys_stats.get("ram_max_mb", 0.0),
        },
        "extra": extra or {},
    }


def save_execution_result(record: Dict[str, Any], raw_rows: Optional[List[Dict[str, Any]]] = None) -> str:
    category = record["category"]
    exec_id = record["execution_id"]

    exec_path = os.path.join("results", "executions", f"{exec_id}.json")
    os.makedirs(os.path.dirname(exec_path), exist_ok=True)
    with open(exec_path, "w", encoding="utf-8") as f:
        json.dump(record, f, indent=2)

    if raw_rows:
        csv_path = os.path.join("results", "raw", category, f"{exec_id}.csv")
        os.makedirs(os.path.dirname(csv_path), exist_ok=True)
        keys = list(raw_rows[0].keys())
        with open(csv_path, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=keys)
            writer.writeheader()
            writer.writerows(raw_rows)

    return exec_path
