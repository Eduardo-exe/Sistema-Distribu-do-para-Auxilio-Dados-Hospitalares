"""Benchmark real de persistência SQLite WAL do Data Collector (escala >1.000.000 ops)."""

import argparse
import os
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Dict, List

from experiments.common import (
    SystemResourceSampler,
    build_execution_record,
    save_execution_result,
)
from interscity.services.data_collector import CollectorDatabase


def run_persistence_campaign(volume: int, batch_size: int = 1000, read_ops: int = 50_000) -> Dict:
    tmpdir = tempfile.mkdtemp(prefix="interscity_db_bench_")
    db_path = os.path.join(tmpdir, "collector_bench.db")
    db = CollectorDatabase(db_path)

    sampler = SystemResourceSampler(interval_s=0.5)
    sampler.start()

    write_latencies: List[float] = []
    read_latencies: List[float] = []
    written = 0
    errors = 0

    t0_write = time.perf_counter()
    for start in range(0, volume, batch_size):
        end = min(volume, start + batch_size)
        batch = [
            (
                f"evt_{i}",
                f"00000000-hosp-4000-8000-{i % 1000:012d}",
                "frequencia_cardiaca",
                (i % 1000) + 1,
                float(70 + (i % 60)),
                '{"frequencia_cardiaca":85,"spo2":98}',
                "2026-12-03T23:00:00Z",
            )
            for i in range(start, end)
        ]
        tb = time.perf_counter()
        try:
            db.insert_sensor_batch(batch)
            written += len(batch)
        except Exception:
            errors += len(batch)
        write_latencies.append((time.perf_counter() - tb) * 1000.0)
    write_duration_s = time.perf_counter() - t0_write

    # Leituras concorrentes
    t0_read = time.perf_counter()
    reads_ok = 0

    def _read_worker(worker_id: int, count: int) -> int:
        ok = 0
        for j in range(count):
            tr = time.perf_counter()
            res = db.query_by_paciente(((worker_id * 100 + j) % 1000) + 1, limit=10)
            if isinstance(res, list):
                ok += 1
            if j % 50 == 0:
                read_latencies.append((time.perf_counter() - tr) * 1000.0)
        return ok

    with ThreadPoolExecutor(max_workers=8) as pool:
        futs = [pool.submit(_read_worker, w, read_ops // 8) for w in range(8)]
        reads_ok = sum(f.result() for f in futs)
    read_duration_s = time.perf_counter() - t0_read

    # Verificação de integridade após reinicialização da conexão
    db.close()
    db_reopened = CollectorDatabase(db_path)
    persisted_count = db_reopened.count_records()
    db_size_mb = os.path.getsize(db_path) / (1024 * 1024)
    db_reopened.close()

    sys_stats = sampler.stop()
    total_ops = volume + (read_ops // 8) * 8
    total_dur = write_duration_s + read_duration_s

    record = build_execution_record(
        category="database",
        scenario=f"sqlite_wal_w{volume}_r{reads_ok}",
        planned_ops=total_ops,
        executed_ops=written + errors + reads_ok,
        success_ops=persisted_count + reads_ok,
        failed_ops=errors + max(0, written - persisted_count),
        duration_s=total_dur,
        concurrency=8,
        latencies_ms=write_latencies + read_latencies,
        sys_stats=sys_stats,
        extra={
            "write_planned": volume,
            "write_persisted": persisted_count,
            "write_duration_s": round(write_duration_s, 4),
            "write_ops_s": round(persisted_count / max(write_duration_s, 0.0001), 2),
            "read_ops": reads_ok,
            "read_duration_s": round(read_duration_s, 4),
            "read_ops_s": round(reads_ok / max(read_duration_s, 0.0001), 2),
            "db_size_mb": round(db_size_mb, 2),
            "integrity_exact_match": persisted_count == volume,
        },
    )
    save_execution_result(record, raw_rows=sys_stats.get("samples"))
    return record


def run_all_persistence() -> List[Dict]:
    results = []
    for vol in (10_000, 50_000, 100_000, 250_000, 500_000, 1_000_000, 2_000_000):
        print(f"[Database] Executando escrita+leitura volume={vol:,}...")
        r = run_persistence_campaign(volume=vol, batch_size=2000, read_ops=40_000)
        print(f"  -> write={r['extra']['write_ops_s']:.0f} ops/s | read={r['extra']['read_ops_s']:.0f} ops/s | persisted={r['extra']['write_persisted']:,}/{vol:,} | size={r['extra']['db_size_mb']:.1f}MB")
        results.append(r)
    return results


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--volume", type=int, default=0)
    args = parser.parse_args()
    if args.volume > 0:
        run_persistence_campaign(args.volume)
    else:
        run_all_persistence()
