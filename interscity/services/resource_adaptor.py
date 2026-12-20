"""InterSCity Resource Adaptor — Integração de dispositivos/recursos hospitalares e streaming AMQP."""

import argparse
import json
import uuid as uuid_lib
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Dict, List

import httpx
import uvicorn
from aio_pika.abc import AbstractIncomingMessage
from fastapi import Depends, FastAPI, HTTPException, Response
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

from interscity.common.config import (
    CATALOG_URL,
    EXCHANGE_ACTUATE_CREATE,
    EXCHANGE_ACTUATE_STATUS,
    EXCHANGE_DATA_STREAM,
    QUEUE_ADAPTOR_ACTUATE_NOTIFY,
)
from interscity.common.metrics import ServiceTelemetry
from interscity.common.rabbitmq import InterSCityAMQPClient
from interscity.common.security import configure_structured_logger, require_auth, sanitize_log_payload
from interscity.hospital_domain import (
    ResourceCreate,
    ResourceUpdate,
    dados_paciente_to_interscity_stream,
    patient_uuid,
)
from server.models import DadosPaciente

logger = configure_structured_logger("interscity.resource_adaptor")


class SubscriptionPayload(BaseModel):
    uuid: str
    capabilities: List[str]
    url: str


def create_app(catalog_url: str = CATALOG_URL, enable_amqp: bool = True) -> FastAPI:
    telemetry = ServiceTelemetry("resource-adaptor")
    amqp = InterSCityAMQPClient() if enable_amqp else None
    http_client: httpx.AsyncClient | None = None
    subscriptions: Dict[str, dict] = {}
    registered_patients: set[int] = set()

    async def handle_actuation_command(message: AbstractIncomingMessage) -> None:
        async with message.process(requeue=False):
            telemetry.inc_amqp("consumed")
            try:
                body = json.loads(message.body.decode("utf-8"))
                res_uuid = body.get("uuid", "")
                capability = body.get("capability", "")
                command_id = body.get("command_id", "")
                # Encaminha para webhook inscrito se houver
                for sub in list(subscriptions.values()):
                    if sub["uuid"] == res_uuid and capability in sub["capabilities"]:
                        if http_client:
                            try:
                                await http_client.post(sub["url"], json=body, timeout=2.0)
                            except Exception:
                                pass
                if amqp and amqp.channel and not amqp.channel.is_closed:
                    await amqp.publish(
                        EXCHANGE_ACTUATE_STATUS,
                        f"{res_uuid}.{capability}",
                        {"command_id": command_id, "status": "processed"},
                    )
                    telemetry.inc_amqp("published")
                telemetry.inc_amqp("acked")
            except Exception as exc:
                telemetry.inc_amqp("nacked")
                logger.warning("Falha no atuador notifier: %s", exc)

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        nonlocal http_client
        http_client = httpx.AsyncClient(timeout=5.0)
        if amqp:
            try:
                await amqp.connect()
                await amqp.subscribe(
                    EXCHANGE_ACTUATE_CREATE,
                    QUEUE_ADAPTOR_ACTUATE_NOTIFY,
                    "#",
                    handle_actuation_command,
                )
            except Exception as exc:
                logger.warning("AMQP indisponível no startup do Adaptor: %s", exc)
        yield
        if http_client:
            await http_client.aclose()
        if amqp:
            await amqp.close()

    app = FastAPI(title="InterSCity Resource Adaptor", version="0.2.1-hospital", lifespan=lifespan)
    app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

    @app.get("/health")
    def health():
        return {"status": "healthy", "service": "resource-adaptor", "amqp_connected": bool(amqp and amqp.connection and not amqp.connection.is_closed)}

    @app.get("/metrics")
    def metrics_endpoint():
        return Response(content=telemetry.prometheus_text(), media_type="text/plain")

    @app.get("/metrics/json")
    def metrics_json():
        return telemetry.snapshot()

    @app.post("/resources", status_code=201)
    @app.post("/components", status_code=201)
    async def register_resource(payload: ResourceCreate, _user: dict = Depends(require_auth)):
        t0 = telemetry.record_start()
        try:
            resp = await http_client.post(f"{catalog_url}/resources", json=payload.model_dump())
            if resp.status_code >= 400:
                telemetry.record_end(t0, False)
                raise HTTPException(status_code=resp.status_code, detail=resp.text)
            telemetry.record_end(t0, True)
            return resp.json()
        except HTTPException:
            raise
        except Exception as exc:
            telemetry.record_end(t0, False)
            raise HTTPException(status_code=502, detail=f"Erro ao contatar Cataloguer: {exc}") from exc

    @app.put("/resources/{res_uuid}")
    @app.put("/components/{res_uuid}")
    async def update_resource(res_uuid: str, patch: ResourceUpdate, _user: dict = Depends(require_auth)):
        t0 = telemetry.record_start()
        resp = await http_client.put(f"{catalog_url}/resources/{res_uuid}", json=patch.model_dump(exclude_none=True))
        if resp.status_code >= 400:
            telemetry.record_end(t0, False)
            raise HTTPException(status_code=resp.status_code, detail=resp.text)
        telemetry.record_end(t0, True)
        return resp.json()

    @app.post("/resources/{res_uuid}/data", status_code=201)
    @app.post("/components/{res_uuid}/data", status_code=201)
    async def post_resource_data(res_uuid: str, payload: dict, _user: dict = Depends(require_auth)):
        """Recebe {data: {capability: [{value, timestamp, ...}]}} e publica em data_stream."""
        t0 = telemetry.record_start()
        data_map = payload.get("data", {})
        if not isinstance(data_map, dict) or not data_map:
            telemetry.record_end(t0, False)
            raise HTTPException(status_code=422, detail="Campo 'data' inválido")

        published = 0
        for capability, entries in data_map.items():
            if not isinstance(entries, list):
                entries = [entries]
            for entry in entries:
                rk = f"{res_uuid}.{capability}"
                if isinstance(entry, dict) and "location" in entry:
                    rk += ".location"
                if amqp and amqp.channel and not amqp.channel.is_closed:
                    await amqp.publish(EXCHANGE_DATA_STREAM, rk, entry)
                    telemetry.inc_amqp("published")
                    published += 1
        telemetry.record_end(t0, True)
        return {"status": "accepted", "uuid": res_uuid, "events_published": published}

    @app.post("/resources/{res_uuid}/data/{capability}", status_code=201)
    @app.post("/components/{res_uuid}/data/{capability}", status_code=201)
    async def post_capability_data(res_uuid: str, capability: str, payload: dict, _user: dict = Depends(require_auth)):
        t0 = telemetry.record_start()
        rk = f"{res_uuid}.{capability}"
        if "location" in payload:
            rk += ".location"
        if amqp and amqp.channel and not amqp.channel.is_closed:
            await amqp.publish(EXCHANGE_DATA_STREAM, rk, payload)
            telemetry.inc_amqp("published")
        telemetry.record_end(t0, True)
        return {"status": "accepted", "uuid": res_uuid, "capability": capability}

    @app.post("/dados")
    async def receber_dados_hospitalares(dados: DadosPaciente, _user: dict = Depends(require_auth)):
        """Adapter de domínio hospitalar: converte DadosPaciente para fluxo InterSCity AMQP."""
        t0 = telemetry.record_start()
        try:
            pid = dados.paciente_id
            res_uuid = patient_uuid(pid)
            if pid not in registered_patients:
                registered_patients.add(pid)
                # Registro best-effort no catálogo para o monitor sintético
                try:
                    await http_client.post(
                        f"{catalog_url}/resources",
                        json={
                            "uuid": res_uuid,
                            "description": f"Monitor Multiparametrico Leito {pid}",
                            "capabilities": ["frequencia_cardiaca", "spo2", "pressao_sistolica", "pressao_diastolica", "temperatura"],
                            "status": "active",
                            "metadata": {"resource_type": "monitor_multiparametrico", "paciente_ref": f"pac_{pid}"},
                        },
                        timeout=1.5,
                    )
                except Exception:
                    pass

            stream_payload = dados_paciente_to_interscity_stream(dados.model_dump())
            if amqp and amqp.channel and not amqp.channel.is_closed:
                await amqp.publish(EXCHANGE_DATA_STREAM, f"{res_uuid}.frequencia_cardiaca", stream_payload)
                telemetry.inc_amqp("published")
            if telemetry.requests_total <= 5:
                logger.info("Telemetria publicada no data_stream: %s", sanitize_log_payload(dados.model_dump()))
            telemetry.record_end(t0, True)
            return {
                "status": "accepted",
                "uuid": res_uuid,
                "paciente_id": pid,
                "timestamp": stream_payload["timestamp"],
                "server_id": "interscity-resource-adaptor",
            }
        except Exception as exc:
            telemetry.record_end(t0, False)
            raise HTTPException(status_code=500, detail=str(exc)) from exc

    @app.post("/subscriptions", status_code=201)
    def create_subscription(sub: SubscriptionPayload, _user: dict = Depends(require_auth)):
        sub_id = str(uuid_lib.uuid4())
        subscriptions[sub_id] = {"id": sub_id, **sub.model_dump(), "created_at": datetime.now(timezone.utc).isoformat()}
        return {"subscription": subscriptions[sub_id]}

    @app.get("/subscriptions")
    def list_subscriptions():
        return {"subscriptions": list(subscriptions.values())}

    @app.get("/subscriptions/{sub_id}")
    def get_subscription(sub_id: str):
        if sub_id not in subscriptions:
            raise HTTPException(status_code=404, detail="Assinatura não encontrada")
        return {"subscription": subscriptions[sub_id]}

    @app.put("/subscriptions/{sub_id}")
    def update_subscription(sub_id: str, sub: SubscriptionPayload):
        if sub_id not in subscriptions:
            raise HTTPException(status_code=404, detail="Assinatura não encontrada")
        subscriptions[sub_id].update(sub.model_dump())
        return {"subscription": subscriptions[sub_id]}

    @app.delete("/subscriptions/{sub_id}")
    def delete_subscription(sub_id: str):
        if sub_id not in subscriptions:
            raise HTTPException(status_code=404, detail="Assinatura não encontrada")
        del subscriptions[sub_id]
        return {"deleted": sub_id}

    return app


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="InterSCity Resource Adaptor")
    parser.add_argument("--port", type=int, default=8001)
    parser.add_argument("--catalog-url", type=str, default=CATALOG_URL)
    args = parser.parse_args()
    uvicorn.run(create_app(catalog_url=args.catalog_url), host="0.0.0.0", port=args.port, log_level="warning")
