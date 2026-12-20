# benchmark_c1000k/coordenador/barreira.py
"""
Gerenciador de Barreira de Sincronização Temporal e Agregação de Métricas C1000K.
Calcula desvios de relógio (clock drift), planeja o instante futuro T0
e consolida os resultados do teste distribuído.
"""

import csv
import json
import math
import os
import random
import statistics
import time
import uuid
from typing import Dict, List, Optional
from datetime import datetime

from benchmark_c1000k.coordenador.models import (
    AgenteInfo,
    AgenteMetricas,
    AgenteRegistro,
    ConfiguracaoTeste,
    ModoTeste,
    RelatorioConsolidado,
    StatusAgente,
    StatusTeste,
)


class GerenciadorSincronizacao:
    def __init__(self):
        self.agentes: Dict[str, AgenteInfo] = {}
        self.metricas_agentes: Dict[str, AgenteMetricas] = {}
        self.config_atual: Optional[ConfiguracaoTeste] = None
        self.status_teste: StatusTeste = StatusTeste.IDLE
        self.teste_id: str = ""
        self.t0_planejado: float = 0.0
        self.t_inicio_coordenador: float = 0.0
        self.t_fim_coordenador: float = 0.0
        self._latencias_amostra: List[float] = []
        self._max_amostras = 25000

    def registrar_agente(self, reg: AgenteRegistro) -> AgenteInfo:
        agente = AgenteInfo(
            agente_id=reg.agente_id,
            ip_origem=reg.ip_origem,
            capacidade_max_conns=reg.capacidade_max_conns,
            linguagem=reg.linguagem,
            status=StatusAgente.ONLINE,
            ultimo_heartbeat=time.time(),
        )
        self.agentes[reg.agente_id] = agente
        return agente

    def atualizar_heartbeat(self, agente_id: str, clock_offset_ms: float = 0.0, rtt_ms: float = 0.0):
        if agente_id in self.agentes:
            ag = self.agentes[agente_id]
            ag.ultimo_heartbeat = time.time()
            ag.clock_offset_ms = clock_offset_ms
            ag.rtt_ms = rtt_ms
            if ag.status == StatusAgente.DESCONECTADO:
                ag.status = StatusAgente.ONLINE

    def purgar_agentes_mortos(self, timeout_segundos: float = 6.0):
        agora = time.time()
        for ag in self.agentes.values():
            if agora - ag.ultimo_heartbeat > timeout_segundos:
                ag.status = StatusAgente.DESCONECTADO

    def alocar_metas(self, total_meta: int) -> Dict[str, int]:
        """Distribui a meta total de conexões/requisições proporcionalmente entre agentes online."""
        ativos = [ag for ag in self.agentes.values() if ag.status in (StatusAgente.ONLINE, StatusAgente.PRONTO)]
        if not ativos:
            return {}

        capacidade_total = sum(ag.capacidade_max_conns for ag in ativos)
        if capacidade_total == 0:
            capacidade_total = len(ativos) * 1000

        alocados = {}
        restante = total_meta

        for i, ag in enumerate(ativos):
            if i == len(ativos) - 1:
                # O último agente absorve o arredondamento
                cota = max(1, restante)
            else:
                cota = max(1, int(total_meta * (ag.capacidade_max_conns / capacidade_total)))
                cota = min(cota, restante)
            ag.alocacao_meta = cota
            alocados[ag.agente_id] = cota
            restante -= cota

        return alocados

    def preparar_teste(self, config: ConfiguracaoTeste) -> dict:
        self.purgar_agentes_mortos()
        ativos = [ag for ag in self.agentes.values() if ag.status != StatusAgente.DESCONECTADO]
        if not ativos:
            return {"erro": "Nenhum agente ativo registrado no Coordenador"}

        self.teste_id = str(uuid.uuid4())
        self.config_atual = config
        self.metricas_agentes.clear()
        self._latencias_amostra.clear()

        alocacoes = self.alocar_metas(config.total_meta)
        for ag in ativos:
            ag.status = StatusAgente.PREPARANDO

        self.status_teste = StatusTeste.PREPARANDO

        return {
            "teste_id": self.teste_id,
            "status": self.status_teste.value,
            "agentes_participantes": len(ativos),
            "alocacoes": alocacoes,
            "meta_total": config.total_meta,
            "modo": config.modo.value,
        }

    def calcular_e_disparar_t0(self, antecedencia_segundos: float = 3.5) -> dict:
        """
        Define o instante de disparo futuro T0 na linha do tempo global (Unix Epoch).
        Leva em conta o RTT máximo dos agentes para garantir que todos recebam o pacote antes de T0.
        """
        agora = time.time()
        max_rtt_s = max((ag.rtt_ms / 1000.0 for ag in self.agentes.values()), default=0.05)
        delta = max(antecedencia_segundos, (max_rtt_s * 3.0) + 0.5)

        self.t0_planejado = agora + delta
        self.t_inicio_coordenador = self.t0_planejado
        self.status_teste = StatusTeste.EXECUTANDO

        for ag in self.agentes.values():
            if ag.status != StatusAgente.DESCONECTADO:
                ag.status = StatusAgente.EXECUTANDO

        return {
            "teste_id": self.teste_id,
            "t0_planejado": self.t0_planejado,
            "t0_iso": datetime.fromtimestamp(self.t0_planejado).strftime("%H:%M:%S.%f")[:-3],
            "antecedencia_segundos": round(delta, 3),
            "status": self.status_teste.value,
        }

    def cancelar_teste(self) -> dict:
        """
        Cancela qualquer teste em andamento e retorna os agentes ao estado ONLINE.
        """
        self.status_teste = StatusTeste.CANCELADO
        self.t0_planejado = 0.0
        for ag in self.agentes.values():
            if ag.status != StatusAgente.DESCONECTADO:
                ag.status = StatusAgente.ONLINE
        self.metricas_agentes.clear()
        self._latencias_amostra.clear()
        return {
            "teste_id": self.teste_id,
            "status": self.status_teste.value,
            "mensagem": "Teste cancelado com sucesso.",
        }

    def registrar_metricas_agente(self, met: AgenteMetricas):
        self.metricas_agentes[met.agente_id] = met
        if met.agente_id in self.agentes:
            self.agentes[met.agente_id].ultimo_heartbeat = time.time()

        # Coleta amostras de latência com Reservatório Fixo
        for lat in met.latencias_amostra_ms:
            if len(self._latencias_amostra) < self._max_amostras:
                self._latencias_amostra.append(lat)
            else:
                idx = random.randint(0, len(self._latencias_amostra) + 100)
                if idx < self._max_amostras:
                    self._latencias_amostra[idx] = lat

    def consolidar_relatorio(self) -> RelatorioConsolidado:
        self.t_fim_coordenador = time.time()
        self.status_teste = StatusTeste.CONCLUIDO

        # Agregação das somas
        conns_sol = sum(m.conexoes_solicitadas for m in self.metricas_agentes.values())
        conns_est = sum(m.conexoes_estabelecidas for m in self.metricas_agentes.values())
        conns_perd = sum(m.conexoes_perdidas for m in self.metricas_agentes.values())
        reqs_env = sum(m.requisicoes_enviadas for m in self.metricas_agentes.values())
        reqs_conc = sum(m.requisicoes_concluidas for m in self.metricas_agentes.values())
        reqs_err = sum(m.requisicoes_erro for m in self.metricas_agentes.values())
        reqs_suc = max(0, reqs_conc - reqs_err)

        # Dispersão temporal real
        primeiros = [m.t_primeiro_envio for m in self.metricas_agentes.values() if m.t_primeiro_envio]
        ultimos = [m.t_ultimo_envio for m in self.metricas_agentes.values() if m.t_ultimo_envio]

        t_min_envio = min(primeiros) if primeiros else None
        t_max_envio = max(ultimos) if ultimos else None
        dispersao_ms = 0.0
        if t_min_envio and t_max_envio:
            dispersao_ms = round(max(0.0, (t_max_envio - t_min_envio) * 1000.0), 2)

        # Duração total e throughput
        duracao_s = max(0.001, (self.t_fim_coordenador - self.t_inicio_coordenador))
        throughput_rps = round(reqs_conc / duracao_s, 1) if reqs_conc > 0 else 0.0

        # Percentis de latência
        p50, p90, p95, p99, pmax = 0.0, 0.0, 0.0, 0.0, 0.0
        if self._latencias_amostra:
            s = sorted(self._latencias_amostra)
            n = len(s)
            p50 = round(float(s[int(n * 0.50)]), 1)
            p90 = round(float(s[min(int(n * 0.90), n - 1)]), 1)
            p95 = round(float(s[min(int(n * 0.95), n - 1)]), 1)
            p99 = round(float(s[min(int(n * 0.99), n - 1)]), 1)
            pmax = round(float(s[-1]), 1)

        agentes_resumo = {}
        for aid, m in self.metricas_agentes.items():
            agentes_resumo[aid] = m.model_dump()

        modo_str = self.config_atual.modo.value if self.config_atual else "desconhecido"
        total_meta = self.config_atual.total_meta if self.config_atual else 0

        rel = RelatorioConsolidado(
            teste_id=self.teste_id,
            modo=modo_str,
            status=self.status_teste.value,
            total_meta=total_meta,
            agentes_ativos=len(self.metricas_agentes),
            conexoes_solicitadas_total=conns_sol,
            conexoes_estabelecidas_total=conns_est,
            conexoes_perdidas_total=conns_perd,
            requisicoes_enviadas_total=reqs_env,
            requisicoes_concluidas_total=reqs_conc,
            requisicoes_sucesso_total=reqs_suc,
            requisicoes_erro_total=reqs_err,
            throughput_rps=throughput_rps,
            t_primeiro_envio=t_min_envio,
            t_ultimo_envio=t_max_envio,
            dispersao_temporal_ms=dispersao_ms,
            latencia_p50_ms=p50,
            latencia_p90_ms=p90,
            latencia_p95_ms=p95,
            latencia_p99_ms=p99,
            latencia_max_ms=pmax,
            agentes_metricas=agentes_resumo,
        )

        return rel

    def exportar_arquivos(self, rel: RelatorioConsolidado, pasta_saida: str) -> dict:
        """Exporta o relatório consolidado em formatos JSON e CSV para evidência irrefutável."""
        os.makedirs(pasta_saida, exist_ok=True)
        timestamp_str = datetime.now().strftime("%Y%m%d_%H%M%S")
        prefixo = f"{rel.modo}_{rel.total_meta}_{timestamp_str}"

        caminho_json = os.path.join(pasta_saida, f"relatorio_{prefixo}.json")
        with open(caminho_json, "w", encoding="utf-8") as f:
            f.write(json.dumps(rel.model_dump(), indent=2, ensure_ascii=False))

        caminho_csv = os.path.join(pasta_saida, f"relatorio_{prefixo}.csv")
        with open(caminho_csv, "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(["Parametro", "Valor"])
            writer.writerow(["Teste ID", rel.teste_id])
            writer.writerow(["Modo", rel.modo])
            writer.writerow(["Meta Total", rel.total_meta])
            writer.writerow(["Agentes Ativos", rel.agentes_ativos])
            writer.writerow(["Conexoes Estabelecidas Total", rel.conexoes_estabelecidas_total])
            writer.writerow(["Conexoes Perdidas Total", rel.conexoes_perdidas_total])
            writer.writerow(["Requisicoes Enviadas Total", rel.requisicoes_enviadas_total])
            writer.writerow(["Requisicoes Concluidas Total", rel.requisicoes_concluidas_total])
            writer.writerow(["Requisicoes Sucesso Total", rel.requisicoes_sucesso_total])
            writer.writerow(["Requisicoes Erro Total", rel.requisicoes_erro_total])
            writer.writerow(["Throughput (RPS)", rel.throughput_rps])
            writer.writerow(["Dispersao Temporal (ms)", rel.dispersao_temporal_ms])
            writer.writerow(["Latencia P50 (ms)", rel.latencia_p50_ms])
            writer.writerow(["Latencia P90 (ms)", rel.latencia_p90_ms])
            writer.writerow(["Latencia P95 (ms)", rel.latencia_p95_ms])
            writer.writerow(["Latencia P99 (ms)", rel.latencia_p99_ms])
            writer.writerow(["Latencia Max (ms)", rel.latencia_max_ms])

        return {"json": caminho_json, "csv": caminho_csv}
