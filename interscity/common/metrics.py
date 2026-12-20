"""Métricas Prometheus e telemetria operacional dos microsserviços InterSCity."""

import threading
import time
from collections import deque
from typing import Dict

from prometheus_client import Counter, Gauge, Histogram, generate_latest

_PROM_CACHE: Dict[str, tuple] = {}


class ServiceTelemetry:
    """Coletor thread-safe de métricas de desempenho, mensageria e persistência."""

    def __init__(self, service_name: str):
        self.service_name = service_name
        self.start_time = time.time()
        self._lock = threading.Lock()
        self._latencies = deque(maxlen=2000)

        self.requests_total = 0
        self.requests_success = 0
        self.requests_error = 0
        self.active_connections = 0

        self.amqp_published = 0
        self.amqp_consumed = 0
        self.amqp_acked = 0
        self.amqp_nacked = 0
        self.amqp_duplicates = 0
        self.amqp_dlq = 0

        self.db_writes = 0
        self.db_reads = 0
        self.db_errors = 0

        safe_name = service_name.replace("-", "_")
        if safe_name not in _PROM_CACHE:
            _PROM_CACHE[safe_name] = (
                Counter(
                    f"interscity_{safe_name}_requests_total",
                    "Total de requisições HTTP processadas",
                    ["status"],
                ),
                Histogram(
                    f"interscity_{safe_name}_request_latency_seconds",
                    "Latência das requisições HTTP",
                ),
                Gauge(
                    f"interscity_{safe_name}_active_connections",
                    "Conexões ativas no serviço",
                ),
            )
        self._prom_requests, self._prom_latency, self._prom_active = _PROM_CACHE[safe_name]

    def record_start(self) -> float:
        with self._lock:
            self.requests_total += 1
            self.active_connections += 1
            self._prom_active.set(self.active_connections)
        return time.perf_counter()

    def record_end(self, t0: float, success: bool = True) -> float:
        elapsed_s = time.perf_counter() - t0
        elapsed_ms = elapsed_s * 1000.0
        with self._lock:
            self.active_connections = max(0, self.active_connections - 1)
            self._prom_active.set(self.active_connections)
            if success:
                self.requests_success += 1
                self._prom_requests.labels(status="success").inc()
            else:
                self.requests_error += 1
                self._prom_requests.labels(status="error").inc()
            self._latencies.append(elapsed_ms)
            self._prom_latency.observe(elapsed_s)
        return elapsed_ms

    def inc_amqp(self, field: str, count: int = 1) -> None:
        with self._lock:
            setattr(self, f"amqp_{field}", getattr(self, f"amqp_{field}") + count)

    def inc_db(self, field: str, count: int = 1) -> None:
        with self._lock:
            setattr(self, f"db_{field}", getattr(self, f"db_{field}") + count)

    def snapshot(self) -> Dict:
        with self._lock:
            uptime = max(time.time() - self.start_time, 0.001)
            lats = sorted(self._latencies) if self._latencies else [0.0]
            n = len(lats)
            return {
                "service": self.service_name,
                "uptime_seconds": round(uptime, 2),
                "requests_total": self.requests_total,
                "requests_success": self.requests_success,
                "requests_error": self.requests_error,
                "active_connections": self.active_connections,
                "throughput_rps": round(self.requests_total / uptime, 2),
                "latency_avg_ms": round(sum(lats) / n, 3),
                "latency_p50_ms": round(lats[int(0.50 * (n - 1))], 3),
                "latency_p95_ms": round(lats[int(0.95 * (n - 1))], 3),
                "latency_p99_ms": round(lats[int(0.99 * (n - 1))], 3),
                "amqp": {
                    "published": self.amqp_published,
                    "consumed": self.amqp_consumed,
                    "acked": self.amqp_acked,
                    "nacked": self.amqp_nacked,
                    "duplicates": self.amqp_duplicates,
                    "dlq": self.amqp_dlq,
                },
                "database": {
                    "writes": self.db_writes,
                    "reads": self.db_reads,
                    "errors": self.db_errors,
                },
            }

    @staticmethod
    def prometheus_text() -> bytes:
        return generate_latest()
