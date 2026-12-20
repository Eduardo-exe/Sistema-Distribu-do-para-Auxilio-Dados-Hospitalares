# benchmark_c1000k/agentes/python_async/agente.py
"""
Agente Distribuído de Alta Performance (Python Asyncio / uvloop).
Capaz de operar em MODO A (C1000K TCP - sustentação de conexões)
e MODO B (HTTP1000K - disparo sincronizado em barreira T0).
"""

import argparse
import asyncio
import os
import random
import socket
import sys
import time
import uuid
from typing import Dict, List, Optional
import httpx

try:
    import psutil
except ImportError:
    psutil = None


class AgenteDistribuido:
    def __init__(
        self,
        coordenador_url: str = "http://localhost:8900",
        agente_id: Optional[str] = None,
        ip_origem: str = "127.0.0.1",
        capacidade_max_conns: int = 50000,
    ):
        self.coordenador_url = coordenador_url.rstrip("/")
        self.agente_id = agente_id or f"agente-{uuid.uuid4().hex[:6]}"
        self.ip_origem = ip_origem
        self.capacidade_max_conns = capacidade_max_conns
        self.clock_offset_s: float = 0.0
        self.rtt_ms: float = 0.0
        self.running = False
        self.cota_alocada: int = 1000
        self.modo_ativo: str = "c1000k_tcp"
        self.target_host = "127.0.0.1"
        self.target_port = 8000
        self.target_url = "http://localhost:8000"

        # Métricas em tempo real
        self.conexoes_solicitadas = 0
        self.conexoes_estabelecidas = 0
        self.conexoes_perdidas = 0
        self.requisicoes_enviadas = 0
        self.requisicoes_concluidas = 0
        self.requisicoes_erro = 0
        self.status_codes = {"2xx": 0, "4xx": 0, "5xx": 0}
        self.latencias_amostra: List[float] = []
        self.t_primeiro_envio: Optional[float] = None
        self.t_ultimo_envio: Optional[float] = None

    async def registrar(self, client: httpx.AsyncClient) -> bool:
        """Registra o agente no coordenador central."""
        payload = {
            "agente_id": self.agente_id,
            "ip_origem": self.ip_origem,
            "capacidade_max_conns": self.capacidade_max_conns,
            "linguagem": "python",
            "versao": "1.0.0",
        }
        try:
            resp = await client.post(f"{self.coordenador_url}/api/agentes/registrar", json=payload, timeout=5.0)
            if resp.status_code == 200:
                print(f"[{self.agente_id}] Registrado com sucesso no Coordenador ({self.coordenador_url})")
                return True
        except Exception as e:
            print(f"[{self.agente_id}] Erro ao registrar no Coordenador: {e}")
        return False

    async def sincronizar_relogio(self, client: httpx.AsyncClient):
        """Calcula o offset do relógio via Ping-Pong com o Coordenador (NTP simplificado)."""
        t0 = time.time()
        try:
            resp = await client.post(
                f"{self.coordenador_url}/api/agentes/heartbeat",
                json={
                    "agente_id": self.agente_id,
                    "t_client_send": t0,
                    "clock_offset_ms": self.clock_offset_s * 1000.0,
                    "rtt_ms": self.rtt_ms,
                },
                timeout=3.0,
            )
            t3 = time.time()
            if resp.status_code == 200:
                data = resp.json()
                t1 = data["t_server_recv"]
                t2 = data["t_server_send"]
                # Estimativa de RTT e Offset
                rtt = (t3 - t0) - (t2 - t1)
                offset = ((t1 - t0) + (t2 - t3)) / 2.0
                self.rtt_ms = round(max(0.001, rtt) * 1000.0, 2)
                self.clock_offset_s = offset
                return data
        except Exception:
            pass
        return None

    def obter_recursos(self) -> tuple[float, float]:
        cpu = 0.0
        ram = 0.0
        if psutil:
            try:
                proc = psutil.Process()
                cpu = proc.cpu_percent()
                ram = proc.memory_info().rss / (1024 * 1024)
            except Exception:
                pass
        return cpu, ram

    async def reportar_metricas(self, client: httpx.AsyncClient):
        cpu, ram = self.obter_recursos()
        payload = {
            "agente_id": self.agente_id,
            "timestamp": time.time(),
            "conexoes_solicitadas": self.conexoes_solicitadas,
            "conexoes_estabelecidas": self.conexoes_estabelecidas,
            "conexoes_perdidas": self.conexoes_perdidas,
            "requisicoes_enviadas": self.requisicoes_enviadas,
            "requisicoes_concluidas": self.requisicoes_concluidas,
            "requisicoes_erro": self.requisicoes_erro,
            "status_codes": dict(self.status_codes),
            "latencias_amostra_ms": self.latencias_amostra[-100:],
            "t_primeiro_envio": self.t_primeiro_envio,
            "t_ultimo_envio": self.t_ultimo_envio,
            "uso_cpu_pct": cpu,
            "uso_ram_mb": ram,
        }
        try:
            await client.post(f"{self.coordenador_url}/api/teste/metricas", json=payload, timeout=2.0)
        except Exception:
            pass

    # ============================================================
    # MODO A: C1000K TCP (Conexões Persistentes em Massa)
    # ============================================================

    async def executar_modo_tcp(self, total_conexoes: int, duracao_s: float):
        print(f"[{self.agente_id}] ⚡ Iniciando MODO A (C1000K TCP): Abrindo {total_conexoes:,} conexões...")
        sockets: List[socket.socket] = []
        self.conexoes_solicitadas = total_conexoes
        self.conexoes_estabelecidas = 0
        self.conexoes_perdidas = 0

        async def abrir_conexao():
            try:
                # Socket non-blocking otimizado com buffers mínimos
                s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                s.setblocking(False)
                s.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
                # Configura buffers pequenos para economizar RAM no cliente
                try:
                    s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 2048)
                    s.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 2048)
                except Exception:
                    pass

                loop = asyncio.get_running_loop()
                await loop.sock_connect(s, (self.target_host, self.target_port))
                self.conexoes_estabelecidas += 1
                sockets.append(s)
            except Exception:
                self.conexoes_perdidas += 1

        # Rampa de abertura controlada em lotes para não estourar SYN backlog
        lote_tamanho = min(500, max(50, total_conexoes // 20))
        for i in range(0, total_conexoes, lote_tamanho):
            atual = min(lote_tamanho, total_conexoes - i)
            tarefas = [abrir_conexao() for _ in range(atual)]
            await asyncio.gather(*tarefas)
            await asyncio.sleep(0.02)

        print(f"[{self.agente_id}] 🟢 Conexões estabelecidas: {self.conexoes_estabelecidas:,} (Perdidas: {self.conexoes_perdidas:,})")

        # Mantém as conexões abertas pela duração planejada
        try:
            t_fim = time.time() + duracao_s
            while time.time() < t_fim:
                await asyncio.sleep(0.5)
        except asyncio.CancelledError:
            print(f"[{self.agente_id}] ⏹️ MODO A cancelado. Fechando sockets...")
            raise
        finally:
            # Encerramento controlado
            print(f"[{self.agente_id}] Encerrando conexões TCP...")
            for s in sockets:
                try:
                    s.close()
                except Exception:
                    pass
            sockets.clear()

    # ============================================================
    # MODO B: HTTP1000K (Disparo Sincronizado no T0)
    # ============================================================

    async def executar_modo_http(self, total_reqs: int, t0_global: float):
        print(f"[{self.agente_id}] 🚀 Preparando MODO B (HTTP1000K): {total_reqs:,} requisições no T0={t0_global:.3f}")

        # Aguarda a barreira de tempo T0 (corrigida pelo desvio de relógio local)
        agora_sincronizado = time.time() + self.clock_offset_s
        tempo_espera = max(0.0, t0_global - agora_sincronizado)
        if tempo_espera > 0:
            print(f"[{self.agente_id}] ⏳ Aguardando T0 em {tempo_espera:.3f}s...")
            await asyncio.sleep(tempo_espera)

        print(f"[{self.agente_id}] ⚡ T0 ALCANÇADO! Disparando {total_reqs:,} requisições coordenadas...")

        limits = httpx.Limits(max_connections=max(100, min(total_reqs, 2000)), max_keepalive_connections=500)
        timeout = httpx.Timeout(timeout=15.0, connect=5.0)

        contador = {"v": 0}
        lock = asyncio.Lock()

        async def worker(client: httpx.AsyncClient):
            while True:
                async with lock:
                    if contador["v"] >= total_reqs:
                        break
                    req_id = contador["v"]
                    contador["v"] += 1

                t_envio = time.time()
                if self.t_primeiro_envio is None:
                    self.t_primeiro_envio = t_envio
                self.t_ultimo_envio = t_envio
                self.requisicoes_enviadas += 1

                is_busca = (req_id % 2 == 0)
                pid = (req_id % 1000) + 1
                headers = {
                    "X-Benchmark-Agent-ID": self.agente_id,
                    "X-Benchmark-Req-ID": str(req_id),
                }

                try:
                    if is_busca:
                        resp = await client.get(f"{self.target_url}/dados/{pid}", headers=headers)
                    else:
                        payload = {
                            "paciente_id": pid,
                            "frequencia_cardiaca": 75,
                            "spo2": 98,
                            "pressao_sistolica": 120,
                            "pressao_diastolica": 80,
                            "temperatura": 36.6,
                            "deteccao_queda": "No",
                            "doenca_prevista": "Normal",
                            "precisao_dados": 95,
                            "alerta_freq_cardiaca": "NORMAL",
                            "alerta_spo2": "NORMAL",
                            "alerta_pressao": "NORMAL",
                            "alerta_temperatura": "NORMAL",
                        }
                        resp = await client.post(f"{self.target_url}/dados", json=payload, headers=headers)

                    lat_ms = (time.time() - t_envio) * 1000.0
                    self.latencias_amostra.append(lat_ms)
                    self.requisicoes_concluidas += 1

                    if 200 <= resp.status_code < 300:
                        self.status_codes["2xx"] = self.status_codes.get("2xx", 0) + 1
                    elif 400 <= resp.status_code < 500:
                        self.status_codes["4xx"] = self.status_codes.get("4xx", 0) + 1
                        self.requisicoes_erro += 1
                    else:
                        self.status_codes["5xx"] = self.status_codes.get("5xx", 0) + 1
                        self.requisicoes_erro += 1

                except Exception:
                    self.requisicoes_concluidas += 1
                    self.requisicoes_erro += 1

        concorrencia = min(total_reqs, 500)
        tarefas = []
        try:
            async with httpx.AsyncClient(limits=limits, timeout=timeout) as client:
                tarefas = [asyncio.create_task(worker(client)) for _ in range(concorrencia)]
                await asyncio.gather(*tarefas)
            print(f"[{self.agente_id}] ✅ Disparo concluído: {self.requisicoes_concluidas:,} requisições processadas.")
        except asyncio.CancelledError:
            print(f"[{self.agente_id}] ⏹️ MODO B cancelado. Interrompendo requisições...")
            for t in tarefas:
                t.cancel()
            raise

    # ============================================================
    # Loop Principal do Agente
    # ============================================================

    async def iniciar(self):
        self.running = True
        self.tarefa_teste: Optional[asyncio.Task] = None
        self.ultimo_t0_executado: float = 0.0
        print(f"[{self.agente_id}] Inicializando agente distribuído...")

        async with httpx.AsyncClient(timeout=10.0) as client:
            # 1. Registro
            while self.running:
                sucesso = await self.registrar(client)
                if sucesso:
                    break
                await asyncio.sleep(2.0)

            # 2. Loop de escuta de comandos e sincronização de relógio
            while self.running:
                info_server = await self.sincronizar_relogio(client)
                if info_server:
                    status_teste = info_server.get("status_teste")
                    t0_planejado = float(info_server.get("t0_planejado", 0.0))
                    meta_alocada = int(info_server.get("meta_alocada", 0) or self.cota_alocada)
                    modo_server = info_server.get("modo")
                    if modo_server:
                        self.modo_ativo = modo_server

                    # Tratamento do comando de CANCELAR
                    if status_teste == "cancelado":
                        if self.tarefa_teste and not self.tarefa_teste.done():
                            print(f"[{self.agente_id}] ⏹️ Teste CANCELADO pelo Coordenador. Abortando execução...")
                            self.tarefa_teste.cancel()
                            try:
                                await self.tarefa_teste
                            except (asyncio.CancelledError, Exception):
                                pass
                            self.tarefa_teste = None
                        self.ultimo_t0_executado = 0.0

                    elif status_teste == "executando" and t0_planejado > 0 and t0_planejado != self.ultimo_t0_executado:
                        self.ultimo_t0_executado = t0_planejado
                        cota = meta_alocada if meta_alocada > 0 else self.cota_alocada
                        print(f"[{self.agente_id}] ⚡ Recebido comando de disparo para T0={t0_planejado:.3f} (Meta: {cota:,})")
                        if self.modo_ativo == "c1000k_tcp":
                            self.tarefa_teste = asyncio.create_task(
                                self.executar_modo_tcp(total_conexoes=cota, duracao_s=15.0)
                            )
                        else:
                            self.tarefa_teste = asyncio.create_task(
                                self.executar_modo_http(total_reqs=cota, t0_global=t0_planejado)
                            )

                await self.reportar_metricas(client)
                await asyncio.sleep(1.0)


def main():
    parser = argparse.ArgumentParser(description="Agente Distribuído C1000K — Sistema Hospitalar SD")
    parser.add_argument("--coordenador", default="http://localhost:8900", help="URL do Coordenador Central")
    parser.add_argument("--id", default="", help="ID único do Agente (opcional)")
    parser.add_argument("--ip", default="127.0.0.1", help="IP de origem do agente")
    parser.add_argument("--capacidade", type=int, default=50000, help="Capacidade máxima de conexões do agente")
    parser.add_argument("--modo", choices=["c1000k_tcp", "http1000k"], default="c1000k_tcp", help="Modo padrão")
    parser.add_argument("--cota", type=int, default=1000, help="Cota padrão")
    args = parser.parse_args()

    agente = AgenteDistribuido(
        coordenador_url=args.coordenador,
        agente_id=args.id or None,
        ip_origem=args.ip,
        capacidade_max_conns=args.capacidade,
    )
    agente.modo_ativo = args.modo
    agente.cota_alocada = args.cota

    try:
        asyncio.run(agente.iniciar())
    except KeyboardInterrupt:
        print("\n⏹️ Agente interrompido pelo usuário.")


if __name__ == "__main__":
    main()
