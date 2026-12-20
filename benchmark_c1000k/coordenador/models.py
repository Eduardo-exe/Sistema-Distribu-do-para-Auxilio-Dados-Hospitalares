# benchmark_c1000k/coordenador/models.py
"""
Modelos de dados e contratos de comunicação do Coordenador Central C1000K.
Garante tipagem estrita e validação dos agentes distribuídos.
"""

from enum import Enum
from typing import Dict, List, Optional
from pydantic import BaseModel, Field


class ModoTeste(str, Enum):
    C1000K_TCP = "c1000k_tcp"      # MODO A: Manutenção de 1M conexões TCP ativas
    HTTP1000K = "http1000k"        # MODO B: Disparo coordenado de 1M requisições HTTP


class StatusAgente(str, Enum):
    ONLINE = "online"
    PREPARANDO = "preparando"
    PRONTO = "pronto"
    EXECUTANDO = "executando"
    CONCLUIDO = "concluido"
    FALHOU = "falhou"
    DESCONECTADO = "desconectado"


class StatusTeste(str, Enum):
    IDLE = "idle"
    CONFIGURADO = "configurado"
    PREPARANDO = "preparando"
    SINCRONIZANDO = "sincronizando"
    EXECUTANDO = "executando"
    CONCLUIDO = "concluido"
    CANCELADO = "cancelado"


class AgenteRegistro(BaseModel):
    agente_id: str
    ip_origem: str
    capacidade_max_conns: int = 50000
    linguagem: str = "python"       # "rust" ou "python"
    versao: str = "1.0.0"


class AgenteInfo(BaseModel):
    agente_id: str
    ip_origem: str
    capacidade_max_conns: int
    linguagem: str
    status: StatusAgente = StatusAgente.ONLINE
    ultimo_heartbeat: float = 0.0
    clock_offset_ms: float = 0.0    # Desvio de relógio estimado vs Coordenador
    rtt_ms: float = 0.0             # Latência de rede ida e volta
    alocacao_meta: int = 0          # Cota de conexões/requisições atribuída pelo coordenador


class AgenteMetricas(BaseModel):
    agente_id: str
    timestamp: float
    conexoes_solicitadas: int = 0
    conexoes_estabelecidas: int = 0
    conexoes_perdidas: int = 0
    requisicoes_enviadas: int = 0
    requisicoes_concluidas: int = 0
    requisicoes_erro: int = 0
    status_codes: Dict[str, int] = Field(default_factory=lambda: {"2xx": 0, "4xx": 0, "5xx": 0})
    latencias_amostra_ms: List[float] = Field(default_factory=list)
    t_primeiro_envio: Optional[float] = None
    t_ultimo_envio: Optional[float] = None
    uso_cpu_pct: float = 0.0
    uso_ram_mb: float = 0.0


class ConfiguracaoTeste(BaseModel):
    modo: ModoTeste = ModoTeste.C1000K_TCP
    target_url: str = "http://localhost:8000"
    target_host: str = "127.0.0.1"
    target_port: int = 8000
    total_meta: int = 1000          # C1K default para validação inicial
    conexoes_por_agente: Optional[int] = None
    ramp_up_segundos: float = 5.0   # Tempo de abertura progressiva
    duracao_segundos: float = 15.0  # Tempo de sustentação
    t0_timestamp: float = 0.0       # Instante futuro de disparo coordenado
    tipo_requisicao: str = "misto"  # "busca", "envio", "misto"
    fechar_conexao_apos_req: bool = True  # Para HTTP1000K puro (1 req por conexão)


class RelatorioConsolidado(BaseModel):
    teste_id: str
    modo: str
    status: str
    total_meta: int
    agentes_ativos: int
    conexoes_solicitadas_total: int
    conexoes_estabelecidas_total: int
    conexoes_perdidas_total: int
    requisicoes_enviadas_total: int
    requisicoes_concluidas_total: int
    requisicoes_sucesso_total: int
    requisicoes_erro_total: int
    throughput_rps: float
    t_primeiro_envio: Optional[float] = None
    t_ultimo_envio: Optional[float] = None
    dispersao_temporal_ms: float = 0.0
    latencia_p50_ms: float = 0.0
    latencia_p90_ms: float = 0.0
    latencia_p95_ms: float = 0.0
    latencia_p99_ms: float = 0.0
    latencia_max_ms: float = 0.0
    agentes_metricas: Dict[str, dict] = Field(default_factory=dict)
