# client/csv_sender.py
"""
Leitor e reprodutor do CSV de dados hospitalares para a plataforma InterSCity.

Envia registros sintéticos via HTTP POST ao API Gateway do InterSCity (/dados),
que encaminha ao Resource Adaptor e publica no exchange data_stream (RabbitMQ).
"""

import argparse
import csv
import os
import sys
import time

import requests

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from interscity.hospital_domain import dados_paciente_to_interscity_stream, patient_uuid
from server.models import converter_registro_csv


def enviar_dados(url: str, csv_path: str, intervalo: float, limite: int = 0, native_interscity: bool = False):
    """Lê o CSV e envia registros progressivamente via HTTP POST para o InterSCity Gateway."""
    if not os.path.exists(csv_path):
        print(f"ERRO: Arquivo CSV não encontrado: {csv_path}")
        sys.exit(1)

    print("=" * 60)
    print(f"  LEITOR DE DADOS — CSV Sender ({'InterSCity Nativo' if native_interscity else 'Hospitalar /dados'})")
    print("=" * 60)
    print(f"  Arquivo:   {csv_path}")
    print(f"  Destino:   {url}")
    print(f"  Intervalo: {intervalo}s")
    print(f"  Limite:    {'todos' if limite == 0 else limite}")
    print("=" * 60)

    enviados = 0
    erros = 0
    registered: set[int] = set()
    base_url = url.rstrip("/")
    if base_url.endswith("/dados"):
        base_url = base_url[:-6]

    with open(csv_path, "r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for registro_csv in reader:
            if limite > 0 and enviados >= limite:
                break

            dados_api = converter_registro_csv(registro_csv)
            enviados += 1

            try:
                if native_interscity:
                    pid = int(dados_api["paciente_id"])
                    res_uuid = patient_uuid(pid)
                    if pid not in registered:
                        registered.add(pid)
                        requests.post(
                            f"{base_url}/adaptor/resources",
                            json={
                                "uuid": res_uuid,
                                "description": f"Monitor Paciente {pid}",
                                "capabilities": ["frequencia_cardiaca", "spo2", "temperatura"],
                                "status": "active",
                            },
                            timeout=5,
                        )
                    stream_body = {"data": {"frequencia_cardiaca": [dados_paciente_to_interscity_stream(dados_api)]}}
                    response = requests.post(f"{base_url}/adaptor/resources/{res_uuid}/data", json=stream_body, timeout=10)
                else:
                    response = requests.post(url, json=dados_api, timeout=10)
                if response.status_code in (200, 201):
                    resp_json = response.json()
                    server_id = resp_json.get("server_id", "interscity")
                    print(
                        f"[{enviados:>5}] ✓ Paciente {dados_api['paciente_id']:>5} → "
                        f"{server_id} | FC={dados_api['frequencia_cardiaca']} "
                        f"SpO2={dados_api['spo2']} Temp={dados_api['temperatura']}"
                    )
                else:
                    erros += 1
                    print(f"[{enviados:>5}] ✗ HTTP {response.status_code}: {response.text}")
            except Exception as exc:
                erros += 1
                print(f"[{enviados:>5}] ✗ Erro de conexão: {exc}")

            if intervalo > 0:
                time.sleep(intervalo)

    print(f"\nConcluído: enviados={enviados}, erros={erros}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Emissor CSV para InterSCity")
    parser.add_argument("--url", default="http://localhost:8000/dados")
    parser.add_argument("--csv", default="data/dataset.csv")
    parser.add_argument("--intervalo", type=float, default=0.5)
    parser.add_argument("--limite", type=int, default=20)
    parser.add_argument("--native-interscity", action="store_true", help="Usar endpoints nativos /adaptor/resources/{uuid}/data")
    args = parser.parse_args()
    enviar_dados(args.url, args.csv, args.intervalo, args.limite, native_interscity=args.native_interscity)
