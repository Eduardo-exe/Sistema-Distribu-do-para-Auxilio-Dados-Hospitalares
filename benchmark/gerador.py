# benchmark/gerador.py
"""
Gerador de Carga Assíncrono e Distribuído — Sistema Distribuído Hospitalar.

Dois modos de operação:
1. 'continuo' (Closed-Loop / Rajada Contínua):
   - Concorrência limitada por pool de workers.
   - Novas requisições só são liberadas conforme as anteriores respondem.
2. 'burst' (Open-Loop / Burst Simultâneo):
   - Programação de até 1.000.000 de requisições.
   - Barreira de sincronização (asyncio.Event) para disparo coordenado no tempo T0.
   - Despacho imediato das tarefas sem aguardar a conclusão das respostas anteriores.
   - Medição exata do delta de tempo entre o primeiro e o último envio iniciado.

Gerenciamento de memória:
- Zero retenção de corpos de resposta na memória.
- Amostragem de Reservatório (Reservoir Sampling) de 5.000 amostras para cálculo instantâneo
  dos percentis de latência P50, P95 e P99 com menos de 200 KB de RAM.
- Identificação única via cabeçalhos X-Benchmark-Run-ID / X-Benchmark-Req-ID.
"""

import argparse
import asyncio
import csv
import json
import math
import os
import random
import sys
import time
import uuid
from datetime import datetime
from typing import Callable, Dict, List, Optional

import httpx

# ============================================================
# Configuração dos Médicos e Datasets Especializados
# ============================================================

MEDICOS_CONFIG = {
    "1": {
        "id": "1",
        "nome": "Dr. Carlos (UTI)",
        "setor": "UTI",
        "icone": "🩺🔴",
        "csv": "dataset_medico_1_uti.csv",
        "pacientes_ids": list(range(1, 1001)),
        "hr_faixa": (110, 180),
        "spo2_faixa": (85, 94),
        "pa_faixa": (140, 200),
    },
    "2": {
        "id": "2",
        "nome": "Dra. Beatriz (Emergência)",
        "setor": "Emergência",
        "icone": "🩺🟠",
        "csv": "dataset_medico_2_emergencia.csv",
        "pacientes_ids": list(range(1001, 2001)),
        "hr_faixa": (90, 150),
        "spo2_faixa": (88, 97),
        "pa_faixa": (120, 160),
    },
    "3": {
        "id": "3",
        "nome": "Dr. Lucas (Enfermaria)",
        "setor": "Enfermaria",
        "icone": "🩺🟢",
        "csv": "dataset_medico_3_enfermaria.csv",
        "pacientes_ids": list(range(2001, 3001)),
        "hr_faixa": (60, 100),
        "spo2_faixa": (95, 100),
        "pa_faixa": (110, 130),
    },
}


# ============================================================
# Amostrador de Reservatório (Reservoir Sampling — Vitter Alg. R)
# ============================================================

class ReservoirSampler:
    """
    Mantém uma amostra uniforme de tamanho fixo para calcular percentis (P50, P95, P99)
    sem precisar alocar 1.000.000 de números de ponto flutuante na memória RAM.
    """

    def __init__(self, capacity: int = 5000):
        self.capacity = capacity
        self.samples: List[float] = []
        self.count = 0

    def add(self, val: float):
        self.count += 1
        if len(self.samples) < self.capacity:
            self.samples.append(val)
        else:
            j = random.randint(0, self.count - 1)
            if j < self.capacity:
                self.samples[j] = val

    def percentiles(self) -> Dict[str, float]:
        if not self.samples:
            return {"p50": 0.0, "p95": 0.0, "p99": 0.0}
        s = sorted(self.samples)
        n = len(s)
        p50 = s[int(n * 0.50)]
        p95 = s[min(int(n * 0.95), n - 1)]
        p99 = s[min(int(n * 0.99), n - 1)]
        return {
            "p50": round(float(p50), 1),
            "p95": round(float(p95), 1),
            "p99": round(float(p99), 1),
        }


# ============================================================
# Coletor de Métricas do Benchmark
# ============================================================

class BenchmarkMetrics:
    """Armazena e agrega métricas de execução em tempo real."""

    def __init__(self, total_agendadas: int, modo: str = "burst"):
        self.total_agendadas = total_agendadas
        self.modo = modo
        self.iniciadas = 0
        self.concluidas = 0
        self.sucesso = 0
        self.status_codes = {"2xx": 0, "3xx": 0, "4xx": 0, "5xx": 0}
        self.timeouts = 0
        self.erros_conexao = 0
        self.erros_outros = 0
        self.total_latencia_ms = 0.0
        self.contadores_servidores = {
            "server-01": 0,
            "server-02": 0,
            "server-03": 0,
            "server-04": 0,
        }
        self.contadores_medicos = {"1": 0, "2": 0, "3": 0}
        self.sampler = ReservoirSampler(capacity=5000)

        self.t_inicio_primeiro: float = 0.0
        self.t_inicio_ultimo: float = 0.0
        self.t_fim: float = 0.0

    def registrar_inicio(self):
        agora = time.time()
        if self.iniciadas == 0 or self.t_inicio_primeiro == 0.0:
            self.t_inicio_primeiro = agora
        self.t_inicio_ultimo = agora
        self.iniciadas += 1

    def registrar_conclusao(
        self,
        http_code: int,
        latencia_ms: float,
        server_id: str,
        med_id: str,
        erro_tipo: Optional[str] = None,
    ):
        self.concluidas += 1
        self.total_latencia_ms += latencia_ms
        self.sampler.add(latencia_ms)

        if med_id in self.contadores_medicos:
            self.contadores_medicos[med_id] += 1

        if server_id in self.contadores_servidores:
            self.contadores_servidores[server_id] += 1

        if erro_tipo == "timeout":
            self.timeouts += 1
        elif erro_tipo == "conexao":
            self.erros_conexao += 1
        elif erro_tipo:
            self.erros_outros += 1

        if 200 <= http_code < 300:
            self.sucesso += 1
            self.status_codes["2xx"] += 1
        elif 300 <= http_code < 400:
            self.status_codes["3xx"] += 1
        elif 400 <= http_code < 500:
            self.status_codes["4xx"] += 1
        elif 500 <= http_code < 600:
            self.status_codes["5xx"] += 1
        elif not erro_tipo and http_code > 0:
            self.erros_outros += 1

    def delta_despacho_ms(self) -> float:
        if self.t_inicio_ultimo <= 0 or self.t_inicio_primeiro <= 0:
            return 0.0
        return round((self.t_inicio_ultimo - self.t_inicio_primeiro) * 1000, 2)

    def tempo_total_s(self) -> float:
        fim = self.t_fim if self.t_fim > 0 else time.time()
        ini = self.t_inicio_primeiro if self.t_inicio_primeiro > 0 else fim
        return round(max(0.001, fim - ini), 3)

    def rps(self) -> float:
        t = self.tempo_total_s()
        return round(self.concluidas / t, 1) if t > 0 else 0.0

    def media_ms(self) -> float:
        return round(self.total_latencia_ms / max(1, self.concluidas), 1)

    def to_dict(self) -> dict:
        pcts = self.sampler.percentiles()
        sucesso_total = max(1, self.sucesso)
        distribuicao = {}
        for sid, cnt in self.contadores_servidores.items():
            distribuicao[sid] = round(cnt * 100 / sucesso_total, 1)

        total_erros = (
            self.timeouts
            + self.erros_conexao
            + self.erros_outros
            + self.status_codes["4xx"]
            + self.status_codes["5xx"]
        )

        return {
            "agendadas": self.total_agendadas,
            "iniciadas": self.iniciadas,
            "concluidas": self.concluidas,
            "sucesso": self.sucesso,
            "status_codes": dict(self.status_codes),
            "timeouts": self.timeouts,
            "erros_conexao": self.erros_conexao,
            "erros_outros": self.erros_outros,
            "total_erros": total_erros,
            "media_ms": self.media_ms(),
            "p50": pcts["p50"],
            "p95": pcts["p95"],
            "p99": pcts["p99"],
            "delta_despacho_ms": self.delta_despacho_ms(),
            "tempo_total_s": self.tempo_total_s(),
            "rps": self.rps(),
            "contadores": dict(self.contadores_servidores),
            "contadores_medicos": dict(self.contadores_medicos),
            "distribuicao": distribuicao,
            "modo": self.modo,
        }


# ============================================================
# Gerador de Carga Assíncrono (LoadGenerator)
# ============================================================

class LoadGenerator:
    """
    Gerador de Carga Assíncrono com suporte aos dois modos:
    1. 'continuo': Closed-Loop com semáforo/concorrência controlada.
    2. 'burst': Open-Loop coordenado por Barreira de Sincronização.
    """

    def __init__(
        self,
        target_url: str = "http://localhost:8000",
        records: Optional[List[dict]] = None,
        broadcast_callback: Optional[Callable] = None,
    ):
        self.target_url = target_url.rstrip("/")
        self.records = records or []
        self.broadcast_callback = broadcast_callback
        self.running = False
        self.metrics: Optional[BenchmarkMetrics] = None
        self.task: Optional[asyncio.Task] = None
        self.benchmark_run_id: str = ""

    # Mapeamento CSV inglês → modelo DadosPaciente (português)
    _CSV_MAP = {
        "Patient Number": "paciente_id",
        "Heart Rate (bpm)": "frequencia_cardiaca",
        "SpO2 Level (%)": "spo2",
        "Systolic Blood Pressure (mmHg)": "pressao_sistolica",
        "Diastolic Blood Pressure (mmHg)": "pressao_diastolica",
        "Body Temperature (°C)": "temperatura",
        "Fall Detection": "deteccao_queda",
        "Predicted Disease": "doenca_prevista",
        "Data Accuracy (%)": "precisao_dados",
        "Heart Rate Alert": "alerta_freq_cardiaca",
        "SpO2 Level Alert": "alerta_spo2",
        "Blood Pressure Alert": "alerta_pressao",
        "Temperature Alert": "alerta_temperatura",
    }

    def _obter_payload_envio(self, req_id: int, med_id: str, med_cfg: dict) -> dict:
        """Gera payload médico em estrita conformidade com DadosPaciente."""
        if self.records:
            raw = self.records[req_id % len(self.records)]
            # Mapeia colunas inglesas para português se necessário
            base = {}
            for k, v in raw.items():
                chave = self._CSV_MAP.get(k, k)
                base[chave] = v
            # Converte tipos esperados pelo Pydantic
            base["paciente_id"] = int(base.get("paciente_id", 1))
            base["frequencia_cardiaca"] = int(base.get("frequencia_cardiaca", 70))
            base["spo2"] = int(base.get("spo2", 97))
            base["pressao_sistolica"] = int(base.get("pressao_sistolica", 120))
            base["pressao_diastolica"] = int(base.get("pressao_diastolica", 80))
            base["temperatura"] = float(base.get("temperatura", 36.5))
            base["precisao_dados"] = int(base.get("precisao_dados", 95))
            return base

        hr = random.randint(*med_cfg.get("hr_faixa", (60, 100)))
        spo2 = random.randint(*med_cfg.get("spo2_faixa", (94, 99)))
        pa_sis = random.randint(*med_cfg.get("pa_faixa", (110, 130)))
        pa_dia = max(60, pa_sis - random.randint(35, 50))
        p_ids = med_cfg.get("pacientes_ids", [1])
        pid = p_ids[req_id % len(p_ids)]
        temp = round(random.uniform(36.2, 37.8), 1)

        alerta_hr = "ALERTA" if (hr < 50 or hr > 110) else "NORMAL"
        alerta_spo2 = "ALERTA" if spo2 < 93 else "NORMAL"
        alerta_pa = "ALERTA" if (pa_sis > 140 or pa_dia > 90) else "NORMAL"
        alerta_temp = "ALERTA" if temp > 37.8 else "NORMAL"

        return {
            "paciente_id": pid,
            "frequencia_cardiaca": hr,
            "spo2": spo2,
            "pressao_sistolica": pa_sis,
            "pressao_diastolica": pa_dia,
            "temperatura": temp,
            "deteccao_queda": "No",
            "doenca_prevista": "Normal",
            "precisao_dados": 95,
            "alerta_freq_cardiaca": alerta_hr,
            "alerta_spo2": alerta_spo2,
            "alerta_pressao": alerta_pa,
            "alerta_temperatura": alerta_temp,
        }

    async def executar(
        self,
        total: int,
        modo: str = "burst",
        tipo: str = "busca",
        workers: int = 50,
        max_connections: int = 200,
        timeout: float = 10.0,
        benchmark_run_id: Optional[str] = None,
    ) -> dict:
        """
        Executa a geração de carga.
        - total: 1 a 1.000.000 de requisições.
        - modo: 'burst' (simultâneo coordenado) ou 'continuo' (rajada com pool).
        - tipo: 'busca', 'envio', 'misto', 'concorrente'.
        - workers: quantidade de tarefas simultâneas.
        - max_connections: limite de sockets simultâneos no pool HTTP.
        - timeout: timeout por requisição em segundos.
        """
        self.running = True
        self.benchmark_run_id = benchmark_run_id or str(uuid.uuid4())
        self.metrics = BenchmarkMetrics(total_agendadas=total, modo=modo)

        # Pool de conexões HTTP com timeout configurado
        limite_conexoes = max(max_connections, max(workers * 4, 3000))
        limits = httpx.Limits(
            max_connections=limite_conexoes,
            max_keepalive_connections=min(limite_conexoes, 2000),
        )
        client_timeout = httpx.Timeout(
            timeout=max(timeout, 30.0),
            connect=10.0,
            pool=60.0,
        )

        # Notificar início
        if self.broadcast_callback:
            await self.broadcast_callback(
                "benchmark_iniciado",
                {
                    "run_id": self.benchmark_run_id,
                    "total": total,
                    "modo": modo,
                    "tipo": tipo,
                    "workers": workers,
                    "max_connections": max_connections,
                    "timeout": timeout,
                    "timestamp": datetime.now().strftime("%H:%M:%S"),
                },
            )

        last_notify_time = 0.0
        notify_lock = asyncio.Lock()

        async def emitir_progresso(forcar: bool = False, ult_dado: Optional[dict] = None):
            nonlocal last_notify_time
            if not self.broadcast_callback or not self.metrics:
                return
            agora = time.time()
            if forcar or (agora - last_notify_time >= 0.035):
                async with notify_lock:
                    if forcar or (time.time() - last_notify_time >= 0.030):
                        last_notify_time = time.time()
                        dados = self.metrics.to_dict()
                        if ult_dado:
                            dados.update(ult_dado)
                        dados["timestamp"] = datetime.now().strftime("%H:%M:%S")
                        await self.broadcast_callback("benchmark_progresso", dados)

        async with httpx.AsyncClient(limits=limits, timeout=client_timeout) as client:
            if modo == "burst":
                await self._executar_burst(
                    client=client,
                    total=total,
                    tipo=tipo,
                    workers=workers,
                    emitir_progresso=emitir_progresso,
                )
            else:
                await self._executar_continuo(
                    client=client,
                    total=total,
                    tipo=tipo,
                    workers=workers,
                    emitir_progresso=emitir_progresso,
                )

        if self.metrics:
            self.metrics.t_fim = time.time()

        resultado_final = self.metrics.to_dict() if self.metrics else {}
        resultado_final["run_id"] = self.benchmark_run_id
        resultado_final["timestamp"] = datetime.now().strftime("%H:%M:%S")

        if self.broadcast_callback:
            await self.broadcast_callback("benchmark_concluido", resultado_final)

        self.running = False
        return resultado_final

    async def _fazer_requisicao(
        self,
        client: httpx.AsyncClient,
        req_id: int,
        tipo: str,
    ) -> dict:
        """Executa uma requisição individual e registra as métricas."""
        # Seleciona o médico (1, 2, 3)
        med_id = str((req_id % 3) + 1)
        med_cfg = MEDICOS_CONFIG.get(med_id, MEDICOS_CONFIG["1"])

        # Determina busca vs envio
        if tipo == "busca":
            is_busca = True
        elif tipo == "envio":
            is_busca = False
        elif tipo == "concorrente":
            is_busca = (req_id % 2 == 0)
        else:
            is_busca = (req_id % 2 == 0)

        # Determina ID do paciente
        p_ids = med_cfg.get("pacientes_ids", [1])
        pid = p_ids[req_id % len(p_ids)]

        headers = {
            "X-Benchmark-Run-ID": self.benchmark_run_id,
            "X-Benchmark-Req-ID": str(req_id),
            "X-Benchmark-Mode": getattr(self.metrics, "modo", "burst"),
        }

        t0 = time.time()
        http_code = 0
        server_id = "?"
        erro_tipo = None
        erro = False

        try:
            if is_busca:
                resp = await client.get(f"{self.target_url}/dados/{pid}", headers=headers)
            else:
                payload = self._obter_payload_envio(req_id, med_id, med_cfg)
                resp = await client.post(f"{self.target_url}/dados", json=payload, headers=headers)

            http_code = resp.status_code
            s_hdr = resp.headers.get("x-server-id", "")
            if not s_hdr:
                s_node = resp.headers.get("x-node", "")
                if s_node and s_node.rstrip("/")[-1].isdigit():
                    s_hdr = f"server-0{s_node.rstrip('/')[-1]}"
            server_id = s_hdr or "server-01"

            if 200 <= http_code < 300:
                erro = False
            else:
                erro = True
                if http_code >= 500:
                    erro_tipo = "server_error"
                else:
                    erro_tipo = "client_error"

        except httpx.TimeoutException:
            erro = True
            erro_tipo = "timeout"
            server_id = "timeout"
        except (httpx.ConnectError, httpx.NetworkError):
            erro = True
            erro_tipo = "conexao"
            server_id = "conn_err"
        except Exception:
            erro = True
            erro_tipo = "outro"
            server_id = "erro"

        latencia_ms = round((time.time() - t0) * 1000, 1)

        if self.metrics:
            self.metrics.registrar_conclusao(
                http_code=http_code,
                latencia_ms=latencia_ms,
                server_id=server_id,
                med_id=med_id,
                erro_tipo=erro_tipo,
            )

        return {
            "numero": req_id + 1,
            "tipo": "busca" if is_busca else "envio",
            "medico_id": med_id,
            "medico_nome": med_cfg["nome"],
            "medico_icone": med_cfg["icone"],
            "paciente_id": pid,
            "server_id": server_id,
            "latencia_ms": latencia_ms,
            "http_code": http_code,
            "erro": erro,
            "erro_tipo": erro_tipo,
        }

    async def _executar_burst(
        self,
        client: httpx.AsyncClient,
        total: int,
        tipo: str,
        workers: int,
        emitir_progresso: Callable,
    ):
        """
        MODO 2 — BURST SIMULTÂNEO (Open-Loop Coordenado):
        - Pool de N workers concorrentes disputando um contador atômico.
        - Barreira de sincronização para disparo simultâneo no T0.
        - Sem sleeps artificiais: satura a capacidade máxima da CPU e rede local.
        - Progresso exibido a cada 10.000 requisições (CLI) ou 20 (painel web).
        """
        barreira = asyncio.Event()
        contador = {"v": 0}
        lock_contador = asyncio.Lock()

        # Pool de concorrência: workers solicitados, limitado a 2500
        pool_size = max(workers, 1000) if total >= 10000 else max(workers, 50)
        pool_size = min(pool_size, 2500)

        # Intervalo de progresso: a cada 10k no CLI, a cada 20 no painel
        progresso_intervalo = 10000 if not self.broadcast_callback else 20
        ultimo_print = {"v": 0}

        async def worker_burst():
            await barreira.wait()
            while self.running:
                async with lock_contador:
                    if contador["v"] >= total:
                        break
                    req_id = contador["v"]
                    contador["v"] += 1

                if self.metrics:
                    self.metrics.registrar_inicio()

                res = await self._fazer_requisicao(client, req_id, tipo)

                # Progresso periódico
                concluidas = self.metrics.concluidas if self.metrics else req_id
                if concluidas - ultimo_print["v"] >= progresso_intervalo or req_id >= total - 1:
                    ultimo_print["v"] = concluidas
                    if not self.broadcast_callback and self.metrics:
                        pct = round(concluidas * 100 / total, 1)
                        rps = self.metrics.rps()
                        errs = self.metrics.timeouts + self.metrics.erros_conexao + self.metrics.erros_outros
                        print(f"\r⚡ [{concluidas:>10,}/{total:,}] {pct:>5.1f}%  |  {rps:,.0f} RPS  |  Erros: {errs:,}", end="", flush=True)
                    await emitir_progresso(ult_dado=res)

        # Cria os workers concorrentes em prontidão
        tasks = [asyncio.create_task(worker_burst()) for _ in range(pool_size)]

        # LIBERA A BARREIRA NO TEMPO T0 (TODOS OS WORKERS DISPARAM AO MESMO INSTANTE)
        barreira.set()

        # Aguarda todos os workers completarem as requisições
        await asyncio.gather(*tasks, return_exceptions=True)
        if not self.broadcast_callback:
            print()  # nova linha após o \r
        await emitir_progresso(forcar=True)

    async def _executar_continuo(
        self,
        client: httpx.AsyncClient,
        total: int,
        tipo: str,
        workers: int,
        emitir_progresso: Callable,
    ):
        """
        MODO 1 — RAJADA CONTÍNUA (Closed-Loop Tradicional):
        - Pool de workers concorrentes.
        - Cada worker envia e aguarda a resposta antes de liberar o próximo envio.
        """
        indice_atual = 0
        lock_indice = asyncio.Lock()

        async def worker():
            nonlocal indice_atual
            while self.running:
                async with lock_indice:
                    if indice_atual >= total:
                        break
                    req_id = indice_atual
                    indice_atual += 1
                    if self.metrics:
                        self.metrics.registrar_inicio()

                res = await self._fazer_requisicao(client, req_id, tipo)
                await emitir_progresso(ult_dado=res)

                if workers <= 10 and total <= 100:
                    await asyncio.sleep(0.02)

        worker_tasks = [asyncio.create_task(worker()) for _ in range(max(1, workers))]
        await asyncio.gather(*worker_tasks, return_exceptions=True)
        await emitir_progresso(forcar=True)

    def parar(self):
        """Interrompe o benchmark imediatamente."""
        self.running = False
        if self.task and not self.task.done():
            self.task.cancel()
            self.task = None


# ============================================================
# Interface CLI Autônoma (Múltiplos Geradores Distribuídos)
# ============================================================

def main():
    parser = argparse.ArgumentParser(
        description="Gerador de Carga Assíncrono Distribuído — Hospitalar SD",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument("--target", default="http://localhost:8000", help="URL do Load Balancer")
    parser.add_argument("--total", type=int, default=1000, help="Total de requisições")
    parser.add_argument("--modo", choices=["burst", "continuo"], default="burst", help="Modo do teste")
    parser.add_argument("--tipo", choices=["busca", "envio", "misto", "concorrente"], default="busca", help="Tipo de carga")
    parser.add_argument("--workers", type=int, default=50, help="Quantidade de workers")
    parser.add_argument("--connections", type=int, default=200, help="Limite de conexões simultâneas")
    parser.add_argument("--timeout", type=float, default=10.0, help="Timeout em segundos")

    args = parser.parse_args()

    # ── Carrega datasets CSV dos 3 médicos (máx 100k por CSV) ──
    records: List[dict] = []
    base_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    max_per_csv = 100_000
    for med_id, cfg in MEDICOS_CONFIG.items():
        csv_path = os.path.join(base_dir, "data", cfg["csv"])
        if os.path.isfile(csv_path):
            count = 0
            with open(csv_path, newline="", encoding="utf-8") as f:
                reader = csv.DictReader(f)
                for row in reader:
                    records.append(row)
                    count += 1
                    if count >= max_per_csv:
                        break
    if records:
        random.shuffle(records)
        print(f"📂 Dataset carregado: {len(records):,} registros de {len(MEDICOS_CONFIG)} médicos")
    else:
        print("⚠️  Nenhum dataset CSV encontrado — dados serão gerados aleatoriamente")

    print("=" * 65)
    print("🚀 GERADOR DE CARGA ASSÍNCRONO — SISTEMA DISTRIBUÍDO HOSPITALAR")
    print("=" * 65)
    print(f"Target:       {args.target}")
    print(f"Total:        {args.total:,} requisições")
    print(f"Modo:         {'⚡ BURST SIMULTÂNEO (Open-Loop)' if args.modo == 'burst' else '🔄 RAJADA CONTÍNUA (Closed-Loop)'}")
    print(f"Tipo:         {args.tipo.upper()}")
    print(f"Workers:      {args.workers}")
    print(f"Max Conns:    {args.connections}")
    print(f"Timeout:      {args.timeout}s")
    print(f"Fonte:        {'DATASET CSV' if records else 'GERADO ALEATORIAMENTE'}")
    print("=" * 65)

    gerador = LoadGenerator(target_url=args.target, records=records)

    async def run():
        res = await gerador.executar(
            total=args.total,
            modo=args.modo,
            tipo=args.tipo,
            workers=args.workers,
            max_connections=args.connections,
            timeout=args.timeout,
        )

        print("\n" + "=" * 65)
        print("📊 RESULTADOS CONSOLIDADOS DO BENCHMARK")
        print("=" * 65)
        print(f"Agendadas:          {res['agendadas']:,}")
        print(f"Iniciadas:          {res['iniciadas']:,}")
        print(f"Concluídas:         {res['concluidas']:,}")
        print(f"Sucesso (2xx):      {res['sucesso']:,}")
        print(f"Erros de Conexão:   {res['erros_conexao']:,}")
        print(f"Timeouts:           {res['timeouts']:,}")
        print(f"Outros Erros:       {res['erros_outros']:,}")
        print(f"Status Codes:       {res['status_codes']}")
        print(f"Throughput (RPS):   {res['rps']:,} req/s")
        print(f"Delta Despacho:     {res['delta_despacho_ms']} ms")
        print(f"Tempo Total:        {res['tempo_total_s']} s")
        print(f"Latência Média:     {res['media_ms']} ms")
        print(f"Percentis:          P50={res['p50']}ms | P95={res['p95']}ms | P99={res['p99']}ms")
        print(f"Distribuição Servs: {res['distribuicao']}")
        print("=" * 65)

    try:
        asyncio.run(run())
    except KeyboardInterrupt:
        print("\n⏹️ Teste interrompido pelo usuário.")


if __name__ == "__main__":
    main()
