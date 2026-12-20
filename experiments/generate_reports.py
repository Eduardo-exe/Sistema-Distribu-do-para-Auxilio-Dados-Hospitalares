"""Gerador automático de relatórios Markdown e PDF consolidados a partir de medições reais."""

import glob
import json
import os
from datetime import datetime, timezone
from typing import Dict, List

from fpdf import FPDF


def load_executions() -> List[Dict]:
    records = []
    for path in sorted(glob.glob("results/executions/*.json")):
        with open(path, "r", encoding="utf-8") as f:
            records.append(json.load(f))
    return records


def _safe_text(text: str) -> str:
    return text.encode("latin-1", "replace").decode("latin-1")


class ScientificPDF(FPDF):
    def header(self):
        self.set_font("Helvetica", "B", 9)
        self.set_text_color(100, 100, 100)
        self.cell(0, 6, _safe_text("InterSCity Hospitalar (v0.2.1 + RabbitMQ 4.4.0) - Relatorio Cientifico Experimental"), align="R", new_x="LMARGIN", new_y="NEXT")

    def footer(self):
        self.set_y(-15)
        self.set_font("Helvetica", "I", 8)
        self.set_text_color(120, 120, 120)
        self.cell(0, 10, f"Pagina {self.page_no()}", align="C")


def generate_consolidated_json(records: List[Dict]) -> str:
    out_path = "results/processed/consolidated_summary.json"
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    by_cat: Dict[str, dict] = {}
    for r in records:
        cat = r["category"]
        if cat not in by_cat:
            by_cat[cat] = {
                "campaigns": 0,
                "planned_ops": 0,
                "executed_ops": 0,
                "success_ops": 0,
                "failed_ops": 0,
                "max_throughput_ops_s": 0.0,
                "min_p50_ms": None,
                "max_p99_ms": 0.0,
            }
        b = by_cat[cat]
        b["campaigns"] += 1
        b["planned_ops"] += r["planned_ops"]
        b["executed_ops"] += r["executed_ops"]
        b["success_ops"] += r["success_ops"]
        b["failed_ops"] += r["failed_ops"]
        b["max_throughput_ops_s"] = max(b["max_throughput_ops_s"], r["throughput_ops_s"])
        p50 = r["latency_ms"]["p50"]
        b["min_p50_ms"] = p50 if b["min_p50_ms"] is None else min(b["min_p50_ms"], p50)
        b["max_p99_ms"] = max(b["max_p99_ms"], r["latency_ms"]["p99"])

    summary = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "total_campaigns": len(records),
        "total_planned_ops": sum(r["planned_ops"] for r in records),
        "total_executed_ops": sum(r["executed_ops"] for r in records),
        "total_success_ops": sum(r["success_ops"] for r in records),
        "total_failed_ops": sum(r["failed_ops"] for r in records),
        "categories": by_cat,
    }
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(summary, f, indent=2)
    return out_path


def generate_pdf_report(title: str, out_path: str, records: List[Dict], categories_filter: List[str] | None = None, include_charts: bool = True) -> str:
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    filtered = [r for r in records if not categories_filter or r["category"] in categories_filter]

    pdf = ScientificPDF()
    pdf.set_auto_page_break(auto=True, margin=15)
    pdf.add_page()

    pdf.set_font("Helvetica", "B", 16)
    pdf.set_text_color(20, 40, 80)
    pdf.cell(0, 10, _safe_text(title), new_x="LMARGIN", new_y="NEXT")
    pdf.set_font("Helvetica", "", 10)
    pdf.set_text_color(60, 60, 60)
    pdf.cell(0, 6, _safe_text(f"Gerado em: {datetime.now(timezone.utc).isoformat()} | Ref: InterSCity v0.2.1 | Broker: RabbitMQ 4.4.0"), new_x="LMARGIN", new_y="NEXT")
    pdf.ln(4)

    # Resumo Executivo
    total_planned = sum(r["planned_ops"] for r in filtered)
    total_exec = sum(r["executed_ops"] for r in filtered)
    total_ok = sum(r["success_ops"] for r in filtered)
    total_err = sum(r["failed_ops"] for r in filtered)
    max_tp = max((r["throughput_ops_s"] for r in filtered), default=0.0)

    pdf.set_font("Helvetica", "B", 12)
    pdf.set_text_color(0, 0, 0)
    pdf.cell(0, 8, _safe_text("1. Resumo Executivo e Balanco de Operacoes"), new_x="LMARGIN", new_y="NEXT")
    pdf.set_font("Helvetica", "", 10)
    pdf.multi_cell(0, 6, _safe_text(
        f"Campanhas executadas: {len(filtered)}\n"
        f"Operacoes planejadas: {total_planned:,}\n"
        f"Operacoes executadas: {total_exec:,} (nao executadas: {total_planned - total_exec:,})\n"
        f"Sucessos: {total_ok:,} | Falhas: {total_err:,}\n"
        f"Throughput maximo medido: {max_tp:,.2f} ops/s"
    ))
    pdf.ln(4)

    # Tabela de campanhas
    pdf.set_font("Helvetica", "B", 12)
    pdf.cell(0, 8, _safe_text("2. Resultados Numericos por Campanha"), new_x="LMARGIN", new_y="NEXT")
    pdf.set_font("Helvetica", "B", 8)
    cols = [("Categoria", 22), ("Cenario", 48), ("Planej.", 20), ("Sucesso", 20), ("Falha", 14), ("Throughput", 24), ("P50(ms)", 18), ("P99(ms)", 18)]
    for lbl, w in cols:
        pdf.cell(w, 6, _safe_text(lbl), border=1)
    pdf.ln()

    pdf.set_font("Helvetica", "", 7.5)
    for r in filtered:
        vals = [
            (r["category"], 22),
            (r["scenario"][:28], 48),
            (f"{r['planned_ops']:,}", 20),
            (f"{r['success_ops']:,}", 20),
            (f"{r['failed_ops']:,}", 14),
            (f"{r['throughput_ops_s']:,.1f}", 24),
            (f"{r['latency_ms']['p50']:.2f}", 18),
            (f"{r['latency_ms']['p99']:.2f}", 18),
        ]
        for v, w in vals:
            pdf.cell(w, 5, _safe_text(str(v)), border=1)
        pdf.ln()

    if include_charts:
        pngs = sorted(glob.glob("results/charts/**/*.png", recursive=True))
        if pngs:
            pdf.add_page()
            pdf.set_font("Helvetica", "B", 12)
            pdf.cell(0, 8, _safe_text("3. Graficos Experimentais (Medicoes Reais)"), new_x="LMARGIN", new_y="NEXT")
            for png in pngs:
                if pdf.get_y() > 210:
                    pdf.add_page()
                pdf.image(png, w=175)
                pdf.ln(3)

    pdf.output(out_path)
    return out_path


def generate_all_reports() -> List[str]:
    records = load_executions()
    if not records:
        print("Nenhuma execução encontrada para gerar relatórios.")
        return []

    paths = [generate_consolidated_json(records)]
    report_specs = [
        ("Relatorio Consolidado de Desempenho - InterSCity Hospitalar", "results/reports/benchmark/relatorio_desempenho.pdf", None, True),
        ("Relatorio de Mensageria RabbitMQ/AMQP", "results/reports/benchmark/relatorio_mensageria.pdf", ["rabbitmq"], False),
        ("Relatorio de Persistencia SQLite WAL", "results/reports/benchmark/relatorio_persistencia.pdf", ["database"], False),
        ("Relatorio de Escalabilidade Horizontal", "results/reports/benchmark/relatorio_escalabilidade.pdf", ["scalability", "concurrency"], False),
        ("Relatorio de Recuperacao e Tolerancia a Falhas", "results/reports/benchmark/relatorio_recuperacao.pdf", ["recovery"], False),
        ("Relatorio de Integridade e Correcao", "results/reports/technical/relatorio_integridade.pdf", None, False),
        ("Relatorio Tecnico Geral da Migracao InterSCity", "results/reports/technical/relatorio_tecnico_geral.pdf", None, False),
        ("Relatorio Cientifico Consolidado - Migracao InterSCity Hospitalar", "results/reports/scientific/relatorio_cientifico_consolidado.pdf", None, True),
    ]
    for title, path, cats, charts in report_specs:
        paths.append(generate_pdf_report(title, path, records, cats, charts))

    print(f"Relatórios gerados: {len(paths)}")
    return paths


if __name__ == "__main__":
    generate_all_reports()
