"""Adaptação do modelo de recursos e capacidades do InterSCity ao Domínio Hospitalar."""

from datetime import datetime, timezone
from typing import Dict, List

from pydantic import BaseModel, Field

HOSPITAL_CAPABILITIES: List[dict] = [
    {"name": "frequencia_cardiaca", "capability_type": "sensor", "description": "Frequência cardíaca do paciente (bpm)"},
    {"name": "spo2", "capability_type": "sensor", "description": "Saturação de oxigênio no sangue (%)"},
    {"name": "pressao_sistolica", "capability_type": "sensor", "description": "Pressão arterial sistólica (mmHg)"},
    {"name": "pressao_diastolica", "capability_type": "sensor", "description": "Pressão arterial diastólica (mmHg)"},
    {"name": "temperatura", "capability_type": "sensor", "description": "Temperatura corporal (°C)"},
    {"name": "deteccao_queda", "capability_type": "sensor", "description": "Detecção de queda do paciente"},
    {"name": "doenca_prevista", "capability_type": "information", "description": "Classificação clínica sintética"},
    {"name": "precisao_dados", "capability_type": "sensor", "description": "Confiabilidade da leitura (%)"},
    {"name": "alerta_clinico", "capability_type": "sensor", "description": "Alertas de sinais vitais (NEWS2/Manchester)"},
    {"name": "ocupacao_leito", "capability_type": "sensor", "description": "Status de ocupação de leito hospitalar"},
    {"name": "disponibilidade_equipamento", "capability_type": "sensor", "description": "Disponibilidade operacional do equipamento"},
    {"name": "consumo_energia", "capability_type": "sensor", "description": "Consumo elétrico do equipamento (W)"},
    {"name": "umidade_ambiente", "capability_type": "sensor", "description": "Umidade relativa da sala/UTI (%)"},
    {"name": "estado_operacional", "capability_type": "sensor", "description": "Estado operacional do dispositivo"},
    {"name": "alarme_uti", "capability_type": "actuator", "description": "Acionamento de alarme visual/sonoro em leito"},
    {"name": "bomba_infusao_fluxo", "capability_type": "actuator", "description": "Ajuste remoto de fluxo em bomba de infusão"},
]

HOSPITAL_RESOURCE_TYPES = {
    "leito_uti",
    "monitor_multiparametrico",
    "sensor_ambiental",
    "equipamento_medico",
    "unidade_hospitalar",
    "setor_clinico",
}


class CapabilityCreate(BaseModel):
    name: str = Field(..., min_length=2, max_length=100)
    capability_type: str = Field(default="sensor", pattern="^(sensor|actuator|information)$")
    description: str = ""


class ResourceCreate(BaseModel):
    uuid: str | None = None
    description: str = Field(..., min_length=1, max_length=255)
    capabilities: List[str] = Field(default_factory=list)
    status: str = Field(default="active", pattern="^(active|inactive)$")
    lat: float = Field(default=-2.53073, ge=-90.0, le=90.0)
    lon: float = Field(default=-44.3068, ge=-180.0, le=180.0)
    collect_interval: int | None = 5
    uri: str | None = None
    metadata: Dict[str, str | int | float | bool] = Field(default_factory=dict)


class ResourceUpdate(BaseModel):
    description: str | None = None
    capabilities: List[str] | None = None
    status: str | None = Field(default=None, pattern="^(active|inactive)$")
    lat: float | None = None
    lon: float | None = None
    collect_interval: int | None = None
    uri: str | None = None
    metadata: Dict[str, str | int | float | bool] | None = None


class ActuatorCommandItem(BaseModel):
    uuid: str
    capabilities: Dict[str, str | int | float | bool]


class ActuatorCommandRequest(BaseModel):
    data: List[ActuatorCommandItem]


def patient_uuid(paciente_id: int) -> str:
    """Gera UUID determinístico RFC-4122-like para monitor de paciente sintético."""
    return f"00000000-hosp-4000-8000-{int(paciente_id):012d}"


def dados_paciente_to_interscity_stream(dados: dict) -> dict:
    """Converte registro hospitalar DadosPaciente para payload data_stream do InterSCity."""
    now_iso = datetime.now(timezone.utc).isoformat()
    return {
        "paciente_id": int(dados["paciente_id"]),
        "value": int(dados["frequencia_cardiaca"]),
        "frequencia_cardiaca": int(dados["frequencia_cardiaca"]),
        "spo2": int(dados["spo2"]),
        "pressao_sistolica": int(dados["pressao_sistolica"]),
        "pressao_diastolica": int(dados["pressao_diastolica"]),
        "temperatura": float(dados["temperatura"]),
        "deteccao_queda": str(dados["deteccao_queda"]),
        "doenca_prevista": str(dados["doenca_prevista"]),
        "precisao_dados": int(dados["precisao_dados"]),
        "alerta_freq_cardiaca": str(dados["alerta_freq_cardiaca"]),
        "alerta_spo2": str(dados["alerta_spo2"]),
        "alerta_pressao": str(dados["alerta_pressao"]),
        "alerta_temperatura": str(dados["alerta_temperatura"]),
        "timestamp": now_iso,
        "date": now_iso,
    }
