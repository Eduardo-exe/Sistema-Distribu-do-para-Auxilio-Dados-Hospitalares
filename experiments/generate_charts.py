"""Gerador automático de gráficos científicos (PNG + SVG) a partir de medições reais."""

import glob
import json
import os
from typing import Dict, List

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd


def load_executions() -> List[Dict]:
    records = []
    for path in sorted(glob.glob("results/executions/*.json")):
        with open(path, "r", encoding="utf-8") as f:
            records.append(json.load(f))
    return records


def _save_fig(fig, subdir: str, name: str) -> List[str]:
    out_dir = os.path.join("results", "charts", subdir)
    os.makedirs(out_dir, exist_ok=True)
    paths = []
    for ext in ("png", "svg"):
        p = os.path.join(out_dir, f"{name}.{ext}")
        fig.savefig(p, dpi=150, bbox_inches="tight")
        paths.append(p)
    plt.close(fig)
    return paths


def _footer(fig, source: str) -> None:
    fig.text(0.5, 0.01, f"Fonte: Medições reais InterSCity Hospitalar (v0.2.1 + RabbitMQ 4.4.0) | {source}",
             ha="center", fontsize=8, color="#555555")


def generate_all_charts() -> List[str]:
    records = load_executions()
    if not records:
        print("Nenhuma execução encontrada em results/executions/.")
        return []

    df = pd.DataFrame(records)
    generated: List[str] = []

    # 1. Throughput por volume de operações (API, RabbitMQ, Database, Resources)
    fig, ax = plt.subplots(figsize=(9, 5))
    for cat, grp in df[df["category"].isin(["api", "rabbitmq", "database", "resources"])].groupby("category"):
        sub = grp[grp["scenario"].str.contains("progressive|sqlite|crud")].sort_values("planned_ops")
        if not sub.empty:
            ax.plot(sub["planned_ops"], sub["throughput_ops_s"], marker="o", label=cat.upper())
    ax.set_xscale("log")
    ax.set_title("1. Throughput por Volume de Operações (Medição Real)")
    ax.set_xlabel("Volume Planejado (ops - escala log)")
    ax.set_ylabel("Throughput (ops/s)")
    ax.grid(True, alpha=0.3)
    ax.legend()
    _footer(fig, "results/executions/*.json")
    generated.extend(_save_fig(fig, "throughput", "01_throughput_by_volume"))

    # 2. Throughput por número de usuários concorrentes
    conc_df = df[df["category"] == "concurrency"].sort_values("concurrency")
    if not conc_df.empty:
        fig, ax = plt.subplots(figsize=(9, 5))
        ax.plot(conc_df["concurrency"], conc_df["throughput_ops_s"], marker="s", color="#1f77b4", label="API Gateway -> Adaptor")
        ax.set_xscale("log")
        ax.set_title("2. Throughput por Usuários Concorrentes (1 a 2000 VUs)")
        ax.set_xlabel("Usuários Virtuais / Concorrência (log)")
        ax.set_ylabel("Throughput (req/s)")
        ax.grid(True, alpha=0.3)
        ax.legend()
        _footer(fig, "Categoria: concurrency")
        generated.extend(_save_fig(fig, "throughput", "02_throughput_by_concurrency"))

    # 3. Latência média por carga
    if not conc_df.empty:
        fig, ax = plt.subplots(figsize=(9, 5))
        ax.plot(conc_df["concurrency"], [l["avg"] for l in conc_df["latency_ms"]], marker="o", color="#ff7f0e", label="Latência Média")
        ax.set_xscale("log")
        ax.set_title("3. Latência Média por Carga Concorrente")
        ax.set_xlabel("Concorrência (VUs - log)")
        ax.set_ylabel("Latência Média (ms)")
        ax.grid(True, alpha=0.3)
        ax.legend()
        _footer(fig, "Categoria: concurrency")
        generated.extend(_save_fig(fig, "latency", "03_avg_latency_by_load"))

    # 4. Comparação P50, P90, P95, P99, P99.9
    if not conc_df.empty:
        fig, ax = plt.subplots(figsize=(10, 5))
        for pkey, lbl in [("p50", "P50"), ("p90", "P90"), ("p95", "P95"), ("p99", "P99"), ("p99_9", "P99.9")]:
            ax.plot(conc_df["concurrency"], [l[pkey] for l in conc_df["latency_ms"]], marker=".", label=lbl)
        ax.set_xscale("log")
        ax.set_title("4. Comparação de Percentis de Latência (P50 a P99.9)")
        ax.set_xlabel("Concorrência (VUs - log)")
        ax.set_ylabel("Latência (ms)")
        ax.grid(True, alpha=0.3)
        ax.legend()
        _footer(fig, "Categoria: concurrency")
        generated.extend(_save_fig(fig, "latency", "04_latency_percentiles_comparison"))

    # 5. Taxa de erros por volume
    fig, ax = plt.subplots(figsize=(9, 5))
    for cat, grp in df[df["category"].isin(["api", "rabbitmq", "database", "resources"])].groupby("category"):
        sub = grp.sort_values("planned_ops")
        ax.plot(sub["planned_ops"], sub["error_rate_pct"], marker="x", label=cat.upper())
    ax.set_xscale("log")
    ax.set_title("5. Taxa de Erros por Volume de Operações")
    ax.set_xlabel("Volume Planejado (ops - log)")
    ax.set_ylabel("Taxa de Erro (%)")
    ax.grid(True, alpha=0.3)
    ax.legend()
    _footer(fig, "Todas as categorias de volume")
    generated.extend(_save_fig(fig, "throughput", "05_error_rate_by_volume"))

    # 6 & 7. CPU e RAM médios/máximos por categoria
    res_agg = df.groupby("category").agg(
        cpu_avg=("resources", lambda s: sum(x["cpu_avg_pct"] for x in s) / len(s)),
        cpu_max=("resources", lambda s: max(x["cpu_max_pct"] for x in s)),
        ram_avg=("resources", lambda s: sum(x["ram_avg_mb"] for x in s) / len(s)),
        ram_max=("resources", lambda s: max(x["ram_max_mb"] for x in s)),
    ).reset_index()

    fig, ax = plt.subplots(figsize=(9, 5))
    ax.bar(res_agg["category"], res_agg["cpu_avg"], label="CPU Média (%)", color="#2ca02c")
    ax.plot(res_agg["category"], res_agg["cpu_max"], marker="o", color="#d62728", label="CPU Máxima (%)")
    ax.set_title("6. Consumo de CPU por Categoria Experimental")
    ax.set_xlabel("Categoria")
    ax.set_ylabel("CPU (%)")
    plt.xticks(rotation=25)
    ax.legend()
    _footer(fig, "Amostragem psutil")
    generated.extend(_save_fig(fig, "resources", "06_cpu_by_category"))

    fig, ax = plt.subplots(figsize=(9, 5))
    ax.bar(res_agg["category"], res_agg["ram_avg"], label="RAM Média (MB)", color="#9467bd")
    ax.plot(res_agg["category"], res_agg["ram_max"], marker="o", color="#d62728", label="RAM Máxima (MB)")
    ax.set_title("7. Consumo de Memória RAM por Categoria Experimental")
    ax.set_xlabel("Categoria")
    ax.set_ylabel("RAM (MB)")
    plt.xticks(rotation=25)
    ax.legend()
    _footer(fig, "Amostragem psutil")
    generated.extend(_save_fig(fig, "resources", "07_ram_by_category"))

    # 8. Consumo de recursos ao longo do tempo (Endurance CSV)
    end_csvs = sorted(glob.glob("results/raw/endurance/*.csv"))
    if end_csvs:
        edf = pd.read_csv(end_csvs[-1])
        fig, ax1 = plt.subplots(figsize=(10, 5))
        if "cpu_percent" in edf.columns:
            ax1.plot(edf["elapsed_s"], edf["cpu_percent"], color="#1f77b4", label="CPU (%)")
        ax1.set_xlabel("Tempo Decorrido (s)")
        ax1.set_ylabel("CPU (%)", color="#1f77b4")
        ax2 = ax1.twinx()
        if "ram_used_mb" in edf.columns:
            ax2.plot(edf["elapsed_s"], edf["ram_used_mb"], color="#d62728", label="RAM (MB)")
        ax2.set_ylabel("RAM (MB)", color="#d62728")
        plt.title("8. Consumo de CPU e RAM ao Longo do Tempo (Resistência)")
        _footer(fig, os.path.basename(end_csvs[-1]))
        generated.extend(_save_fig(fig, "resources", "08_resource_consumption_timeline"))

    # 9, 10, 11, 12. Mensageria RabbitMQ
    rmq_df = df[df["category"] == "rabbitmq"]
    rmq_prog = rmq_df[rmq_df["scenario"].str.startswith("progressive")].sort_values("planned_ops")
    if not rmq_prog.empty:
        fig, ax = plt.subplots(figsize=(9, 5))
        ax.plot(rmq_prog["planned_ops"], [x["publish_throughput_mps"] for x in rmq_prog["extra"]], marker="o", label="Publicação (msg/s)")
        ax.set_xscale("log")
        ax.set_title("9. RabbitMQ — Taxa de Publicação por Volume (10k a 5M)")
        ax.set_xlabel("Volume de Mensagens (log)")
        ax.set_ylabel("Mensagens / segundo")
        ax.grid(True, alpha=0.3)
        ax.legend()
        _footer(fig, "RabbitMQ 4.4.0 Topic Exchange data_stream")
        generated.extend(_save_fig(fig, "messaging", "09_rabbitmq_publish_rate"))

        fig, ax = plt.subplots(figsize=(9, 5))
        ax.plot(rmq_prog["planned_ops"], [x["consume_throughput_mps"] for x in rmq_prog["extra"]], marker="s", color="#2ca02c", label="Consumo + ACK (msg/s)")
        ax.set_xscale("log")
        ax.set_title("10. RabbitMQ — Taxa de Consumo e Confirmação por Volume")
        ax.set_xlabel("Volume de Mensagens (log)")
        ax.set_ylabel("Mensagens / segundo")
        ax.grid(True, alpha=0.3)
        ax.legend()
        _footer(fig, "RabbitMQ 4.4.0 data-collector.data.stream")
        generated.extend(_save_fig(fig, "messaging", "10_rabbitmq_consume_rate"))

    rmq_pref = rmq_df[rmq_df["scenario"].str.startswith("prefetch")]
    rmq_cons = rmq_df[rmq_df["scenario"].str.startswith("consumers")]
    if not rmq_pref.empty or not rmq_cons.empty:
        fig, ax = plt.subplots(figsize=(9, 5))
        if not rmq_pref.empty:
            ax.plot([x["prefetch"] for x in rmq_pref["extra"]], [x["consume_throughput_mps"] for x in rmq_pref["extra"]], marker="o", label="Variação Prefetch (4 cons)")
        if not rmq_cons.empty:
            ax.plot([x["consumers"] * 100 for x in rmq_cons["extra"]], [x["consume_throughput_mps"] for x in rmq_cons["extra"]], marker="^", label="Variação Consumidores (x100)")
        ax.set_title("11. RabbitMQ — Impacto de Prefetch e Número de Consumidores")
        ax.set_xlabel("Parâmetro (Prefetch / Consumidores x100)")
        ax.set_ylabel("Throughput de Consumo (msg/s)")
        ax.grid(True, alpha=0.3)
        ax.legend()
        _footer(fig, "Volume: 100.000 mensagens")
        generated.extend(_save_fig(fig, "messaging", "11_rabbitmq_prefetch_consumers"))

    rmq_pay = rmq_df[rmq_df["scenario"].str.startswith("payload")]
    if not rmq_pay.empty:
        fig, ax = plt.subplots(figsize=(9, 5))
        ax.bar([str(x["payload_bytes"]) + "B" for x in rmq_pay["extra"]], [x["consume_throughput_mps"] for x in rmq_pay["extra"]], color="#17becf")
        ax.set_title("12. RabbitMQ — Throughput por Tamanho de Payload")
        ax.set_xlabel("Tamanho do Payload (bytes)")
        ax.set_ylabel("Throughput de Consumo (msg/s)")
        _footer(fig, "Volume: 100.000 mensagens")
        generated.extend(_save_fig(fig, "messaging", "12_rabbitmq_payload_size"))

    # 13 & 14. Persistência
    db_df = df[df["category"] == "database"].sort_values("planned_ops")
    if not db_df.empty:
        fig, ax = plt.subplots(figsize=(9, 5))
        ax.plot(db_df["planned_ops"], [x["write_duration_s"] for x in db_df["extra"]], marker="o", label="Escrita (s)")
        ax.plot(db_df["planned_ops"], [x["read_duration_s"] for x in db_df["extra"]], marker="s", label="Leitura (s)")
        ax.set_xscale("log")
        ax.set_title("13. Persistência SQLite WAL — Tempo de Escrita e Leitura")
        ax.set_xlabel("Volume Total (ops - log)")
        ax.set_ylabel("Duração (segundos)")
        ax.grid(True, alpha=0.3)
        ax.legend()
        _footer(fig, "Categoria: database")
        generated.extend(_save_fig(fig, "persistence", "13_persistence_duration"))

        fig, ax = plt.subplots(figsize=(9, 5))
        ax.plot(db_df["planned_ops"], [x["write_ops_s"] for x in db_df["extra"]], marker="o", label="Escrita (ops/s)")
        ax.plot(db_df["planned_ops"], [x["read_ops_s"] for x in db_df["extra"]], marker="s", label="Leitura (ops/s)")
        ax.set_xscale("log")
        ax.set_title("14. Persistência — Taxa de Escrita vs Leitura Concorrente")
        ax.set_xlabel("Volume Total (ops - log)")
        ax.set_ylabel("Operações / segundo")
        ax.grid(True, alpha=0.3)
        ax.legend()
        _footer(fig, "Categoria: database")
        generated.extend(_save_fig(fig, "persistence", "14_persistence_read_write_ops"))

    # 15. Escalabilidade horizontal
    scal_df = df[df["category"] == "scalability"]
    if not scal_df.empty:
        scal_df = scal_df.assign(inst=[x["instances"] for x in scal_df["extra"]]).sort_values("inst")
        fig, ax = plt.subplots(figsize=(8, 5))
        ax.bar(scal_df["inst"].astype(str), scal_df["throughput_ops_s"], color="#2ca02c")
        ax.set_title("15. Escalabilidade Horizontal (1 a 4 Instâncias Resource Adaptor)")
        ax.set_xlabel("Número de Instâncias")
        ax.set_ylabel("Throughput (req/s)")
        _footer(fig, "Volume: 50.000 reqs, Concorrência: 100")
        generated.extend(_save_fig(fig, "throughput", "15_horizontal_scalability"))

    # 16. Recuperação após falhas
    rec_df = df[df["category"] == "recovery"]
    if not rec_df.empty:
        fig, ax = plt.subplots(figsize=(8, 5))
        rec_times = [x.get("recovery_time_s", 0) for x in rec_df["extra"]]
        ax.bar(rec_df["scenario"], rec_times, color="#ff7f0e")
        ax.set_title("16. Tempo de Recuperação após Falha do Data Collector")
        ax.set_xlabel("Cenário")
        ax.set_ylabel("Tempo de Recuperação (s)")
        _footer(fig, "Categoria: recovery")
        generated.extend(_save_fig(fig, "recovery", "16_recovery_time_after_failure"))

    # 17. Comparação entre cenários
    fig, ax = plt.subplots(figsize=(10, 5))
    cat_tp = df.groupby("category")["throughput_ops_s"].max().sort_values(ascending=False)
    ax.bar(cat_tp.index, cat_tp.values, color="#1f77b4")
    ax.set_title("17. Comparação de Throughput Máximo por Categoria")
    ax.set_xlabel("Categoria")
    ax.set_ylabel("Throughput Máximo (ops/s)")
    plt.xticks(rotation=25)
    _footer(fig, "Todas as categorias")
    generated.extend(_save_fig(fig, "throughput", "17_scenario_comparison"))

    # 18. Integridade dos dados (Sucesso vs Falha por categoria)
    fig, ax = plt.subplots(figsize=(10, 5))
    int_agg = df.groupby("category").agg(ok=("success_ops", "sum"), fail=("failed_ops", "sum")).reset_index()
    ax.bar(int_agg["category"], int_agg["ok"], label="Sucesso", color="#2ca02c")
    ax.bar(int_agg["category"], int_agg["fail"], bottom=int_agg["ok"], label="Falha", color="#d62728")
    ax.set_yscale("log")
    ax.set_title("18. Integridade e Balanço de Operações por Categoria (Log)")
    ax.set_xlabel("Categoria")
    ax.set_ylabel("Total de Operações (log)")
    plt.xticks(rotation=25)
    ax.legend()
    _footer(fig, "Balanço: planejadas = executadas + não executadas")
    generated.extend(_save_fig(fig, "recovery", "18_data_integrity_balance"))

    # 19. Evolução da latência em testes prolongados
    if end_csvs:
        edf = pd.read_csv(end_csvs[-1])
        fig, ax = plt.subplots(figsize=(10, 5))
        ax.plot(edf["elapsed_s"], edf["avg_latency_ms"], color="#9467bd", label="Latência Média (ms)")
        ax.set_title("19. Evolução da Latência no Teste de Resistência")
        ax.set_xlabel("Tempo Decorrido (s)")
        ax.set_ylabel("Latência Média (ms)")
        ax.grid(True, alpha=0.3)
        ax.legend()
        _footer(fig, os.path.basename(end_csvs[-1]))
        generated.extend(_save_fig(fig, "latency", "19_endurance_latency_evolution"))

    # 20. Identificação do ponto de saturação (Stress)
    str_df = df[df["category"] == "stress"].sort_values("concurrency")
    if not str_df.empty:
        fig, ax1 = plt.subplots(figsize=(9, 5))
        ax1.plot(str_df["concurrency"], str_df["throughput_ops_s"], marker="o", color="#1f77b4", label="Throughput (req/s)")
        ax1.set_xscale("log")
        ax1.set_xlabel("Concorrência (VUs - log)")
        ax1.set_ylabel("Throughput (req/s)", color="#1f77b4")
        ax2 = ax1.twinx()
        ax2.plot(str_df["concurrency"], [l["p99"] for l in str_df["latency_ms"]], marker="s", color="#d62728", label="Latência P99 (ms)")
        ax2.set_ylabel("Latência P99 (ms)", color="#d62728")
        plt.title("20. Identificação do Ponto de Saturação (Estresse)")
        _footer(fig, "Categoria: stress")
        generated.extend(_save_fig(fig, "latency", "20_stress_saturation_point"))

    print(f"Total de arquivos de gráficos gerados (PNG + SVG): {len(generated)}")
    return generated


if __name__ == "__main__":
    generate_all_charts()
