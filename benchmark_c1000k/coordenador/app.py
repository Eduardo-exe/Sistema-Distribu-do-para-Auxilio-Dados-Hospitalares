# benchmark_c1000k/coordenador/app.py
"""
Servidor FastAPI do Coordenador Central C1000K.
Gerencia o registro de agentes, barreira de sincronização temporal (T0),
orquestração dos testes e agregação de métricas em tempo real.
"""

import asyncio
import os
import time
from contextlib import asynccontextmanager
from typing import List
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException
from fastapi.middleware.cors import CORSMiddleware

from benchmark_c1000k.coordenador.barreira import GerenciadorSincronizacao
from benchmark_c1000k.coordenador.models import (
    AgenteMetricas,
    AgenteRegistro,
    ConfiguracaoTeste,
    RelatorioConsolidado,
    StatusAgente,
    StatusTeste,
)

gerenciador = GerenciadorSincronizacao()
ws_clientes: List[WebSocket] = []


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Background Task: Verificação de Heartbeats e Broadcast
    async def loop_monitoramento():
        while True:
            await asyncio.sleep(1.0)
            gerenciador.purgar_agentes_mortos()
            if ws_clientes:
                dados = {
                    "tipo": "status_coordenador",
                    "status_teste": gerenciador.status_teste.value,
                    "agentes_total": len(gerenciador.agentes),
                    "agentes_online": len([a for a in gerenciador.agentes.values() if a.status.value == "online"]),
                    "t0_planejado": gerenciador.t0_planejado,
                    "timestamp": time.time(),
                }
                for ws in list(ws_clientes):
                    try:
                        await ws.send_json(dados)
                    except Exception:
                        if ws in ws_clientes:
                            ws_clientes.remove(ws)

    task = asyncio.create_task(loop_monitoramento())
    yield
    task.cancel()


app = FastAPI(
    title="Coordenador Central C1000K — Sistema Distribuído Hospitalar",
    version="1.0.0",
    description="Orquestrador central de agentes distribuídos para testes C1000K TCP e HTTP Coordenado.",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


# ============================================================
# Rotas de Gestão de Agentes
# ============================================================

@app.post("/api/agentes/registrar")
async def registrar_agente(reg: AgenteRegistro):
    agente = gerenciador.registrar_agente(reg)
    return {"status": "registrado", "agente": agente.model_dump()}


@app.post("/api/agentes/heartbeat")
async def heartbeat_agente(dados: dict):
    """
    Clock Sync (NTP Simplificado):
    O agente envia seu 't_client_send', o coordenador anota 't_server_recv'
    e retorna ambos para que o agente calcule seu clock drift com precisão de microssegundos.
    """
    agente_id = dados.get("agente_id", "")
    t_client_send = float(dados.get("t_client_send", 0.0))
    t_server_recv = time.time()

    clock_offset_ms = float(dados.get("clock_offset_ms", 0.0))
    rtt_ms = float(dados.get("rtt_ms", 0.0))

    gerenciador.atualizar_heartbeat(agente_id, clock_offset_ms, rtt_ms)

    return {
        "status": "ok",
        "t_client_send": t_client_send,
        "t_server_recv": t_server_recv,
        "t_server_send": time.time(),
        "status_teste": gerenciador.status_teste.value,
        "t0_planejado": gerenciador.t0_planejado,
    }


@app.get("/api/agentes")
async def listar_agentes():
    gerenciador.purgar_agentes_mortos()
    return {
        "total": len(gerenciador.agentes),
        "agentes": [a.model_dump() for a in gerenciador.agentes.values()],
    }


# ============================================================
# Rotas de Orquestração do Teste
# ============================================================

@app.post("/api/teste/preparar")
async def preparar_teste(config: ConfiguracaoTeste):
    res = gerenciador.preparar_teste(config)
    if "erro" in res:
        raise HTTPException(status_code=400, detail=res["erro"])

    # Notifica via WebSocket
    if ws_clientes:
        for ws in list(ws_clientes):
            try:
                await ws.send_json({"tipo": "teste_preparado", "dados": res})
            except Exception:
                pass

    return res


@app.post("/api/teste/disparar")
async def disparar_t0(dados: dict = None):
    antecedencia = float(dados.get("antecedencia_segundos", 3.5)) if dados else 3.5
    res = gerenciador.calcular_e_disparar_t0(antecedencia_segundos=antecedencia)

    # Broadcast imediato do T0 para todos os clientes e agentes conectados
    if ws_clientes:
        for ws in list(ws_clientes):
            try:
                await ws.send_json({"tipo": "t0_disparado", "dados": res})
            except Exception:
                pass

    return res


@app.post("/api/teste/metricas")
async def receber_metricas(met: AgenteMetricas):
    gerenciador.registrar_metricas_agente(met)
    return {"status": "ok"}


@app.get("/api/teste/status")
async def status_teste():
    conns_est = sum(m.conexoes_estabelecidas for m in gerenciador.metricas_agentes.values())
    conns_perd = sum(m.conexoes_perdidas for m in gerenciador.metricas_agentes.values())
    reqs_conc = sum(m.requisicoes_concluidas for m in gerenciador.metricas_agentes.values())
    reqs_err = sum(m.requisicoes_erro for m in gerenciador.metricas_agentes.values())

    agora = time.time()
    t_decorrido = max(0.0, agora - gerenciador.t_inicio_coordenador) if gerenciador.t_inicio_coordenador > 0 else 0.0

    primeiros = [m.t_primeiro_envio for m in gerenciador.metricas_agentes.values() if m.t_primeiro_envio]
    ultimos = [m.t_ultimo_envio for m in gerenciador.metricas_agentes.values() if m.t_ultimo_envio]
    dispersao_ms = 0.0
    if primeiros and ultimos:
        dispersao_ms = round(max(0.0, (max(ultimos) - min(primeiros)) * 1000.0), 2)

    p50 = 0.0
    p99 = 0.0
    if gerenciador._latencias_amostra:
        arr = sorted(gerenciador._latencias_amostra)
        p50 = arr[int(len(arr) * 0.50)]
        p99 = arr[min(len(arr) - 1, int(len(arr) * 0.99))]

    st_val = gerenciador.status_teste.value
    return {
        "teste_id": gerenciador.teste_id,
        "status": st_val,
        "estado": st_val,
        "t0_planejado": gerenciador.t0_planejado,
        "agentes_reportando": len(gerenciador.metricas_agentes),
        "conexoes_estabelecidas": conns_est,
        "conexoes_perdidas": conns_perd,
        "requisicoes_concluidas": reqs_conc,
        "requisicoes_erro": reqs_err,
        "tempo_decorrido_s": round(t_decorrido, 2),
        "dispersao_ms": dispersao_ms,
        "latencia_p50_ms": round(p50, 1),
        "latencia_p99_ms": round(p99, 1),
    }


@app.post("/api/teste/finalizar")
async def finalizar_teste():
    rel = gerenciador.consolidar_relatorio()
    pasta_relatorios = os.path.join(
        os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "relatorios"
    )
    arquivos = gerenciador.exportar_arquivos(rel, pasta_relatorios)

    resultado = rel.model_dump()
    resultado["arquivos_gerados"] = arquivos

    if ws_clientes:
        for ws in list(ws_clientes):
            try:
                await ws.send_json({"tipo": "teste_concluido", "dados": resultado})
            except Exception:
                pass

    return resultado


@app.post("/api/teste/cancelar")
async def cancelar_teste():
    resultado = gerenciador.cancelar_teste()
    if ws_clientes:
        for ws in list(ws_clientes):
            try:
                await ws.send_json({"tipo": "teste_cancelado", "dados": resultado})
            except Exception:
                pass
    return resultado


# ============================================================
# WebSocket para Visualização e Agentes
# ============================================================

@app.websocket("/ws/coordenador")
async def websocket_endpoint(websocket: WebSocket):
    await websocket.accept()
    ws_clientes.append(websocket)
    try:
        while True:
            data = await websocket.receive_text()
    except WebSocketDisconnect:
        if websocket in ws_clientes:
            ws_clientes.remove(websocket)
    except Exception:
        if websocket in ws_clientes:
            ws_clientes.remove(websocket)
