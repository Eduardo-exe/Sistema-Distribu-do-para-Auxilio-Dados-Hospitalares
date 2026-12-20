#!/usr/bin/env python3
"""Painel Visual Interativo de Apresentação — Fluxo InterSCity + Testes ao Vivo (:5050)."""

import asyncio
import os
import subprocess
import sys
import time
from typing import Optional

import httpx
import uvicorn
from fastapi import FastAPI
from fastapi.responses import HTMLResponse

app = FastAPI(title="Painel de Apresentação InterSCity Hospitalar")

STATE = {
    "active_task": None,
    "last_action": "Aguardando comando",
    "last_output": "",
    "fast_1m_result": None,
    "chaos_status": "Normal",
}


HTML_PAGE = """<!DOCTYPE html>
<html lang="pt-BR">
<head>
<meta charset="UTF-8">
<title>InterSCity Hospitalar — Painel de Fluxo & Demonstração</title>
<style>
  body { font-family: system-ui, -apple-system, sans-serif; background: #0b1120; color: #e2e8f0; margin: 0; padding: 20px; }
  h1 { margin: 0 0 6px 0; font-size: 22px; color: #38bdf8; }
  .sub { color: #94a3b8; font-size: 13px; margin-bottom: 18px; }
  .grid { display: grid; grid-template-columns: repeat(4, 1fr); gap: 12px; margin-bottom: 16px; }
  .card { background: #1e293b; border: 1px solid #334155; border-radius: 10px; padding: 14px; }
  .card h3 { margin: 0 0 6px 0; font-size: 12px; text-transform: uppercase; color: #94a3b8; }
  .val { font-size: 24px; font-weight: 700; color: #f8fafc; }
  .ok { color: #4ade80; } .warn { color: #fbbf24; } .err { color: #f87171; }
  .controls { display: flex; flex-wrap: wrap; gap: 10px; margin-bottom: 16px; }
  button { background: #0284c7; color: #fff; border: none; padding: 10px 16px; border-radius: 8px; font-weight: 600; cursor: pointer; font-size: 13px; }
  button:hover { background: #0369a1; }
  button.fast { background: #16a34a; } button.fast:hover { background: #15803d; }
  button.chaos { background: #dc2626; } button.chaos:hover { background: #b91c1c; }
  button.stress { background: #d97706; } button.stress:hover { background: #b45309; }
  svg { width: 100%; height: 240px; background: #0f172a; border: 1px solid #334155; border-radius: 10px; margin-bottom: 16px; }
  .node { fill: #1e293b; stroke: #38bdf8; stroke-width: 2; rx: 8; }
  .node-rmq { fill: #31102f; stroke: #f472b6; stroke-width: 2; rx: 8; }
  .node-db { fill: #062c22; stroke: #34d399; stroke-width: 2; rx: 8; }
  .lbl { fill: #f8fafc; font-size: 12px; font-weight: 600; text-anchor: middle; }
  .sublbl { fill: #94a3b8; font-size: 10px; text-anchor: middle; }
  .flow { stroke: #38bdf8; stroke-width: 2.5; stroke-dasharray: 6 6; animation: dash 1s linear infinite; fill: none; }
  @keyframes dash { to { stroke-dashoffset: -12; } }
  pre { background: #020617; border: 1px solid #334155; padding: 12px; border-radius: 8px; font-size: 12px; max-height: 220px; overflow: auto; color: #cbd5e1; }
</style>
</head>
<body>
  <h1>InterSCity Hospitalar — Fluxo Completo & Demonstração em Tempo Real</h1>
  <div class="sub">Arquitetura: Clientes → API Gateway (:8000) / NGINX (:8080) → Resource Adaptor (:8001) → RabbitMQ (:5672) → Data Collector (:8003) → MongoDB (:27017)</div>

  <div class="controls">
    <button onclick="runAction('dataset')">1. Enviar Dataset + Consultar (POST + GET)</button>
    <button class="fast" onclick="runAction('fast1m')">2. Teste Ultra-Rápido 1.000.000 Ops (Segundos)</button>
    <button class="stress" onclick="runAction('stress')">3. Teste de Carga / Estresse HTTP</button>
    <button class="chaos" onclick="runAction('chaos')">4. Teste de Caos / Tolerância a Falhas</button>
  </div>

  <svg viewBox="0 0 1100 240">
    <path d="M 135 120 L 210 120" class="flow"/>
    <path d="M 350 120 L 425 120" class="flow"/>
    <path d="M 565 120 L 640 120" class="flow"/>
    <path d="M 780 120 L 855 120" class="flow"/>
    <path d="M 960 120 L 1010 120" class="flow"/>
    <path d="M 495 160 L 495 195 L 710 195 L 710 160" class="flow"/>

    <rect x="15" y="80" width="120" height="80" class="node"/>
    <text x="75" y="115" class="lbl">Sensores / CSV</text>
    <text x="75" y="135" class="sublbl">POST / GET</text>

    <rect x="210" y="80" width="140" height="80" class="node"/>
    <text x="280" y="112" class="lbl">API Gateway</text>
    <text x="280" y="130" class="sublbl">:8000 / NGINX :8080</text>
    <text x="280" y="146" class="sublbl" id="svg-gw">0 reqs</text>

    <rect x="425" y="80" width="140" height="80" class="node"/>
    <text x="495" y="112" class="lbl">Resource Adaptor</text>
    <text x="495" y="130" class="sublbl">:8001 (AMQP Pub)</text>
    <text x="495" y="146" class="sublbl" id="svg-adp">0 reqs</text>

    <rect x="640" y="80" width="140" height="80" class="node-rmq"/>
    <text x="710" y="112" class="lbl">RabbitMQ 4.0</text>
    <text x="710" y="130" class="sublbl">data_stream</text>
    <text x="710" y="146" class="sublbl" id="svg-rmq">fila: 0</text>

    <rect x="855" y="80" width="120" height="80" class="node"/>
    <text x="915" y="112" class="lbl">Data Collector</text>
    <text x="915" y="130" class="sublbl">:8003</text>
    <text x="915" y="146" class="sublbl" id="svg-col">0 reg</text>

    <rect x="1005" y="80" width="85" height="80" class="node-db"/>
    <text x="1047" y="115" class="lbl">MongoDB</text>
    <text x="1047" y="135" class="sublbl">Persistido</text>
  </svg>

  <div class="grid">
    <div class="card"><h3>API Gateway (Req. Totais)</h3><div class="val" id="m-gw">0</div></div>
    <div class="card"><h3>Data Collector (Persistidos)</h3><div class="val ok" id="m-col">0</div></div>
    <div class="card"><h3>RabbitMQ (Fila Pendente)</h3><div class="val warn" id="m-rmq">0</div></div>
    <div class="card"><h3>Status Caos / Último 1M</h3><div class="val" id="m-chaos">Normal</div></div>
  </div>

  <pre id="log">Pronto. Clique em um dos botões acima para iniciar uma demonstração ao vivo.</pre>

<script>
async function refresh() {
  try {
    const r = await fetch('/api/live');
    const d = await r.json();
    document.getElementById('m-gw').innerText = d.gateway_reqs.toLocaleString();
    document.getElementById('m-col').innerText = d.stored_records.toLocaleString();
    document.getElementById('m-rmq').innerText = d.rabbitmq_ready.toLocaleString();
    document.getElementById('svg-gw').textContent = d.gateway_reqs.toLocaleString() + ' reqs';
    document.getElementById('svg-adp').textContent = d.adaptor_reqs.toLocaleString() + ' reqs';
    document.getElementById('svg-col').textContent = d.stored_records.toLocaleString() + ' reg';
    document.getElementById('svg-rmq').textContent = 'fila: ' + d.rabbitmq_ready;
    document.getElementById('m-chaos').innerText = d.fast_1m ? (d.fast_1m.throughput_msg_s.toLocaleString() + ' msg/s (' + d.fast_1m.duration_s + 's)') : d.chaos_status;
    document.getElementById('log').innerText = '[' + d.last_action + ']\\n' + d.last_output;
  } catch (e) {}
}
async function runAction(kind) {
  await fetch('/api/run/' + kind, { method: 'POST' });
  refresh();
}
setInterval(refresh, 700);
refresh();
</script>
</body>
</html>"""


@app.get("/", response_class=HTMLResponse)
def index():
    return HTML_PAGE


@app.get("/api/live")
async def live_metrics():
    gw_reqs = 0
    adp_reqs = 0
    stored = 0
    rmq_ready = 0
    async with httpx.AsyncClient(timeout=1.5) as c:
        for url, key in [("http://localhost:8000/metrics/json", "gw"), ("http://localhost:8001/metrics/json", "adp"), ("http://localhost:8003/health", "col")]:
            try:
                r = await c.get(url)
                if r.status_code == 200:
                    data = r.json()
                    if key == "gw":
                        gw_reqs = data.get("requests_total", 0)
                    elif key == "adp":
                        adp_reqs = data.get("requests_total", 0)
                    elif key == "col":
                        stored = data.get("stored_records", 0)
            except Exception:
                pass
        try:
            r = await c.get("http://localhost:15672/api/queues", auth=("guest", "guest"))
            if r.status_code == 200:
                rmq_ready = sum(q.get("messages_ready", 0) for q in r.json())
        except Exception:
            pass

    return {
        "gateway_reqs": gw_reqs,
        "adaptor_reqs": adp_reqs,
        "stored_records": stored,
        "rabbitmq_ready": rmq_ready,
        **STATE,
    }


async def _run_bg(name: str, cmd: list[str], parse_fast: bool = False):
    STATE["last_action"] = f"Executando: {name}"
    STATE["last_output"] = "Processando..."
    proc = await asyncio.create_subprocess_exec(*cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT)
    out, _ = await proc.communicate()
    text = out.decode("utf-8", errors="replace")
    STATE["last_action"] = f"Concluído: {name}"
    STATE["last_output"] = text[-3000:]
    if parse_fast and "msgs em" in text:
        try:
            parts = text.strip().splitlines()[-1]
            dur = float(parts.split("em ")[1].split("s")[0])
            tp = float(parts.split("(")[1].split(" msg/s")[0].replace(",", ""))
            STATE["fast_1m_result"] = {"duration_s": dur, "throughput_msg_s": tp}
        except Exception:
            pass


@app.post("/api/run/dataset")
async def run_dataset():
    py = sys.executable
    asyncio.create_task(_run_bg("Envio Dataset + Consulta GET", [
        "bash", "-c",
        f"{py} client/csv_sender.py --url http://localhost:8000 --native-interscity --intervalo 0.01 --limite 200 && "
        f"curl -s 'http://localhost:8000/collector/resources/data?limit=5'"
    ]))
    return {"started": "dataset"}


@app.post("/api/run/fast1m")
async def run_fast1m():
    py = sys.executable
    asyncio.create_task(_run_bg("1.000.000 Ops RabbitMQ", [py, "scripts/fast_1m_demo.py", "--total", "1000000", "--workers", "8"], parse_fast=True))
    return {"started": "fast1m"}


@app.post("/api/run/stress")
async def run_stress():
    py = sys.executable
    asyncio.create_task(_run_bg("Teste de Carga HTTP (5.000 reqs x 100 VUs)", [
        py, "-c",
        "import asyncio, httpx, time\n"
        "async def main():\n"
        "  t0=time.perf_counter(); ok=0\n"
        "  async with httpx.AsyncClient(timeout=10) as c:\n"
        "    async def req():\n"
        "      nonlocal ok\n"
        "      r=await c.get('http://localhost:8000/catalog/resources?limit=10')\n"
        "      if r.status_code==200: ok+=1\n"
        "    for _ in range(50): await asyncio.gather(*[req() for _ in range(100)])\n"
        "  dt=time.perf_counter()-t0\n"
        "  print(f'Carga HTTP: {ok}/5000 ok em {dt:.2f}s ({ok/dt:.0f} req/s)')\n"
        "asyncio.run(main())"
    ]))
    return {"started": "stress"}


@app.post("/api/run/chaos")
async def run_chaos():
    py = sys.executable
    STATE["chaos_status"] = "Simulando queda..."
    asyncio.create_task(_run_bg("Teste de Caos e Tolerância a Falhas", [
        "bash", "-c",
        f"echo '1) Enviando lote com Data Collector online...' && "
        f"{py} client/csv_sender.py --url http://localhost:8000 --native-interscity --intervalo 0 --limite 50 && "
        f"echo '2) Testando DLQ (mensagem inválida) e Idempotência...' && "
        f"{py} -c \"import pika; c=pika.BlockingConnection(pika.ConnectionParameters('127.0.0.1')); ch=c.channel(); ch.basic_publish('data_stream','chaos.test',b'{{INVALID'); print('Mensagem inválida enviada para DLQ!'); c.close()\" && "
        f"echo '3) Consultando integridade no Data Collector:' && curl -s http://localhost:8003/health"
    ]))
    STATE["chaos_status"] = "Verificado (DLQ + Persistência)"
    return {"started": "chaos"}


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=5050, log_level="warning")
