#!/usr/bin/env python3
"""Orquestrador CLI da Plataforma InterSCity Hospitalar."""

import argparse
import asyncio
import os
import subprocess
import sys

import httpx


def cmd_health():
    services = {
        "api-gateway": "http://localhost:8000/health",
        "resource-adaptor": "http://localhost:8001/health",
        "resource-cataloguer": "http://localhost:8002/health",
        "data-collector": "http://localhost:8003/health",
        "resource-discoverer": "http://localhost:8004/health",
        "actuator-controller": "http://localhost:8005/health",
    }
    for name, url in services.items():
        try:
            r = httpx.get(url, timeout=2.0)
            print(f"[OK]   {name:<22} -> {r.status_code} {r.json()}")
        except Exception as exc:
            print(f"[FAIL] {name:<22} -> {exc}")


def main():
    parser = argparse.ArgumentParser(description="CLI de Automação InterSCity Hospitalar")
    parser.add_argument(
        "action",
        choices=[
            "install",
            "health",
            "test-functional",
            "test-integration",
            "bench-rabbitmq",
            "bench-persistence",
            "bench-api",
            "bench-stress",
            "bench-endurance",
            "bench-recovery",
            "charts",
            "reports",
            "full-campaign",
        ],
    )
    parser.add_argument("--volume", type=int, default=0)
    parser.add_argument("--duration", type=int, default=60)
    args = parser.parse_args()

    py = sys.executable
    if args.action == "install":
        subprocess.run([py, "-m", "pip", "install", "-r", "requirements.txt"], check=True)
    elif args.action == "health":
        cmd_health()
    elif args.action == "test-functional":
        subprocess.run([py, "-m", "pytest", "tests/test_marco1.py", "tests/test_marco2.py", "tests/test_marco3.py", "-v"], check=True)
    elif args.action == "test-integration":
        subprocess.run(["bash", "scripts/run_with_rabbitmq.sh", py, "-m", "pytest", "tests/test_interscity_core.py", "-v"], check=True)
    elif args.action == "bench-rabbitmq":
        cmd = ["bash", "scripts/run_with_rabbitmq.sh", py, "-m", "experiments.bench_rabbitmq"]
        if args.volume > 0:
            cmd.extend(["--volume", str(args.volume)])
        subprocess.run(cmd, check=True)
    elif args.action == "bench-persistence":
        cmd = [py, "-m", "experiments.bench_persistence"]
        if args.volume > 0:
            cmd.extend(["--volume", str(args.volume)])
        subprocess.run(cmd, check=True)
    elif args.action == "bench-api":
        subprocess.run(["bash", "scripts/run_with_rabbitmq.sh", py, "-m", "experiments.bench_api_and_resources"], check=True)
    elif args.action in ("bench-stress", "bench-endurance", "bench-recovery"):
        subprocess.run(["bash", "scripts/run_with_rabbitmq.sh", py, "-m", "experiments.bench_stress_endurance_recovery", "--endurance-s", str(args.duration)], check=True)
    elif args.action == "charts":
        subprocess.run([py, "-m", "experiments.generate_charts"], check=True)
    elif args.action == "reports":
        subprocess.run([py, "-m", "experiments.generate_reports"], check=True)
    elif args.action == "full-campaign":
        subprocess.run(["bash", "scripts/run_with_rabbitmq.sh", py, "-m", "experiments.bench_rabbitmq"], check=True)
        subprocess.run([py, "-m", "experiments.bench_persistence"], check=True)
        subprocess.run(["bash", "scripts/run_with_rabbitmq.sh", py, "-m", "experiments.bench_api_and_resources"], check=True)
        subprocess.run(["bash", "scripts/run_with_rabbitmq.sh", py, "-m", "experiments.bench_stress_endurance_recovery", "--endurance-s", str(args.duration)], check=True)
        subprocess.run([py, "-m", "experiments.generate_charts"], check=True)
        subprocess.run([py, "-m", "experiments.generate_reports"], check=True)


if __name__ == "__main__":
    main()
