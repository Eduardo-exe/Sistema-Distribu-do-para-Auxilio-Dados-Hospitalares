"""Registra automaticamente as 16 capacidades hospitalares em uma instância oficial do InterSCity."""

import argparse
import os
import sys

import httpx

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from interscity.hospital_domain import HOSPITAL_CAPABILITIES


def bootstrap_capabilities(catalog_url: str) -> None:
    base = catalog_url.rstrip("/")
    created = 0
    existing = 0
    for cap in HOSPITAL_CAPABILITIES:
        r = httpx.post(f"{base}/capabilities", json=cap, timeout=5.0)
        if r.status_code in (200, 201):
            created += 1
        elif r.status_code == 422:
            existing += 1
        else:
            print(f"[WARN] {cap['name']}: HTTP {r.status_code} {r.text}")
    print(f"Capacidades hospitalares sincronizadas em {base}: criadas={created}, já existentes={existing}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Bootstrap de capacidades hospitalares no InterSCity")
    parser.add_argument("--catalog-url", default=os.getenv("CATALOG_URL", "http://localhost:8000/catalog"))
    args = parser.parse_args()
    bootstrap_capabilities(args.catalog_url)
