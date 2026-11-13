#!/usr/bin/env python3
"""
Script de geração de dataset hospitalar em larga escala (3 Milhões de Registros).
Gera:
  - data/dataset.csv: 3.000.000 de registros unificados
  - data/dataset_medico_1_uti.csv: 1.000.000 de registros (Dr. Carlos - UTI)
  - data/dataset_medico_2_emergencia.csv: 1.000.000 de registros (Dra. Beatriz - Emergência)
  - data/dataset_medico_3_enfermaria.csv: 1.000.000 de registros (Dr. Lucas - Enfermaria)
"""

import csv
import os
import sys
import time

PROJETO_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA_DIR = os.path.join(PROJETO_DIR, "data")

TOTAL_RECORDS = 3_000_000
PER_MEDICO = 1_000_000


def gerar_datasets():
    t0 = time.time()
    print("=" * 65)
    print("🏥 GERADOR DE DATASET HOSPITALAR — 3 MILHÕES DE REGISTROS")
    print("=" * 65)

    orig_dataset = os.path.join(DATA_DIR, "dataset.csv")
    if not os.path.exists(orig_dataset):
        # Fallback para raiz se necessário
        orig_dataset = os.path.join(PROJETO_DIR, "Synthetic_patient-HealthCare-Monitoring_dataset.csv")

    # Ler amostras base
    print(f"📖 Lendo amostras base de: {orig_dataset}...")
    with open(orig_dataset, "r", encoding="utf-8") as f:
        reader = csv.reader(f)
        header = next(reader)
        base_rows = list(reader)

    total_base = len(base_rows)
    print(f"✓ {total_base:,} amostras base carregadas. Cabeçalho: {len(header)} colunas.")

    # Amostras específicas por perfil
    # Medico 1 (UTI): Heart Disease e Hypertension
    rows_uti = [r for r in base_rows if r[7] in ("Heart Disease", "Hypertension")]
    if not rows_uti:
        rows_uti = base_rows

    # Medico 2 (Emergencia): Asthma, Traumas, etc.
    rows_emerg = [r for r in base_rows if r[7] == "Asthma" or r[6] == "Yes"]
    if not rows_emerg:
        rows_emerg = base_rows

    # Medico 3 (Enfermaria): Diabetes Mellitus e Healthy
    rows_enferm = [r for r in base_rows if r[7] in ("Diabetes Mellitus", "Healthy")]
    if not rows_enferm:
        rows_enferm = base_rows

    print(f"  • UTI base: {len(rows_uti):,} amostras")
    print(f"  • Emergência base: {len(rows_emerg):,} amostras")
    print(f"  • Enfermaria base: {len(rows_enferm):,} amostras")

    # 1. Gerar data/dataset_medico_1_uti.csv (1.000.000 registros)
    caminho_m1 = os.path.join(DATA_DIR, "dataset_medico_1_uti.csv")
    print(f"\n⏳ Gerando {PER_MEDICO:,} registros para Dr. Carlos (UTI)...")
    _escrever_dataset(caminho_m1, header, rows_uti, PER_MEDICO, id_offset=1)

    # 2. Gerar data/dataset_medico_2_emergencia.csv (1.000.000 registros)
    caminho_m2 = os.path.join(DATA_DIR, "dataset_medico_2_emergencia.csv")
    print(f"⏳ Gerando {PER_MEDICO:,} registros para Dra. Beatriz (Emergência)...")
    _escrever_dataset(caminho_m2, header, rows_emerg, PER_MEDICO, id_offset=1)

    # 3. Gerar data/dataset_medico_3_enfermaria.csv (1.000.000 registros)
    caminho_m3 = os.path.join(DATA_DIR, "dataset_medico_3_enfermaria.csv")
    print(f"⏳ Gerando {PER_MEDICO:,} registros para Dr. Lucas (Enfermaria)...")
    _escrever_dataset(caminho_m3, header, rows_enferm, PER_MEDICO, id_offset=1)

    # 4. Gerar data/dataset.csv consolidado (3.000.000 registros)
    caminho_total = os.path.join(DATA_DIR, "dataset.csv")
    print(f"⏳ Gerando {TOTAL_RECORDS:,} registros consolidados em data/dataset.csv...")
    _escrever_dataset(caminho_total, header, base_rows, TOTAL_RECORDS, id_offset=1)

    elapsed = time.time() - t0
    print("\n" + "=" * 65)
    print(f"✅ GERAÇÃO CONCLUÍDA EM {elapsed:.2f}s!")
    print(f"  • {caminho_total} ({TOTAL_RECORDS:,} registros)")
    print(f"  • {caminho_m1} ({PER_MEDICO:,} registros)")
    print(f"  • {caminho_m2} ({PER_MEDICO:,} registros)")
    print(f"  • {caminho_m3} ({PER_MEDICO:,} registros)")
    print("=" * 65)


def _escrever_dataset(caminho_saida: str, header: list, rows_base: list, total_alvo: int, id_offset: int = 1):
    n_base = len(rows_base)
    temp_saida = caminho_saida + ".tmp"
    with open(temp_saida, "w", encoding="utf-8", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(header)
        batch = []
        batch_size = 50_000
        for i in range(total_alvo):
            orig = rows_base[i % n_base]
            # Novo Patient Number sequencial
            row = [str(id_offset + i)] + orig[1:]
            batch.append(row)
            if len(batch) >= batch_size:
                writer.writerows(batch)
                batch = []
        if batch:
            writer.writerows(batch)
    os.replace(temp_saida, caminho_saida)


if __name__ == "__main__":
    gerar_datasets()

