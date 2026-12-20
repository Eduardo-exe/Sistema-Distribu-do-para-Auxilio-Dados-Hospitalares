"""Segurança, autenticação JWT, RBAC e conformidade LGPD para domínio hospitalar."""

import hashlib
import logging
import time
from typing import Optional

import jwt
from fastapi import Header, HTTPException, status

from interscity.common.config import AUTH_ENABLED, JWT_ALGORITHM, JWT_SECRET


def pseudonymize_patient_id(paciente_id: int | str) -> str:
    """Gera pseudônimo determinístico para logs sem expor ID clínico real."""
    digest = hashlib.sha256(f"lgpd:{paciente_id}".encode("utf-8")).hexdigest()[:12]
    return f"pac_{digest}"


def sanitize_log_payload(payload: dict) -> dict:
    """Remove ou mascara campos clínicos sensíveis antes de registrar em log."""
    masked = dict(payload)
    if "paciente_id" in masked:
        masked["paciente_id"] = pseudonymize_patient_id(masked["paciente_id"])
    for sensitive_key in ("doenca_prevista", "nome", "cpf", "prontuario"):
        if sensitive_key in masked:
            masked[sensitive_key] = "***REDACTED***"
    return masked


def create_access_token(subject: str, role: str = "medico", ttl_seconds: int = 3600) -> str:
    """Emite token JWT assinado para acesso autenticado aos microsserviços."""
    now = int(time.time())
    payload = {
        "sub": subject,
        "role": role,
        "iat": now,
        "exp": now + ttl_seconds,
    }
    return jwt.encode(payload, JWT_SECRET, algorithm=JWT_ALGORITHM)


def verify_access_token(token: str) -> dict:
    """Valida token JWT e retorna claims."""
    try:
        return jwt.decode(token, JWT_SECRET, algorithms=[JWT_ALGORITHM])
    except jwt.PyJWTError as exc:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail=f"Token inválido ou expirado: {exc}",
        ) from exc


async def require_auth(
    authorization: Optional[str] = Header(default=None),
) -> Optional[dict]:
    """Dependência FastAPI para proteção de endpoints quando AUTH_ENABLED=True."""
    if not AUTH_ENABLED:
        return {"sub": "anonymous", "role": "system"}
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Cabeçalho Authorization Bearer obrigatório",
        )
    token = authorization.split(" ", 1)[1].strip()
    return verify_access_token(token)


def configure_structured_logger(name: str) -> logging.Logger:
    """Configura logger estruturado com formato padronizado."""
    logger = logging.getLogger(name)
    if not logger.handlers:
        handler = logging.StreamHandler()
        formatter = logging.Formatter(
            "%(asctime)s | %(levelname)s | %(name)s | %(message)s"
        )
        handler.setFormatter(formatter)
        logger.addHandler(handler)
        logger.setLevel(logging.INFO)
    return logger
