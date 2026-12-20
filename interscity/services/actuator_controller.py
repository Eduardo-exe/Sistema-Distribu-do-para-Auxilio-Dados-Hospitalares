"""InterSCity Actuator Controller — Controle e rastreabilidade de comandos a atuadores."""

import argparse
import json
import os
import sqlite3
import threading
import uuid as uuid_lib
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import List

import uvicorn
from aio_pika.abc import AbstractIncomingMessage
from fastapi import Depends, FastAPI, HTTPException, Response
from fastapi.middleware.cors import CORSMiddleware

from interscity.common.config import (
    ACTUATOR_DB_PATH,
    EXCHANGE_ACTUATE_CREATE,
    EXCHANGE_ACTUATE_STATUS,
    EXCHANGE_RESOURCE_CREATE,
    EXCHANGE_RESOURCE_UPDATE,
    QUEUE_ACTUATOR_COMMAND_STATUS,
    QUEUE_ACTUATOR_RESOURCE_CREATE,
    QUEUE_ACTUATOR_RESOURCE_UPDATE,
)
from interscity.common.metrics import ServiceTelemetry
from interscity.common.rabbitmq import InterSCityAMQPClient
from interscity.common.security import configure_structured_logger, require_auth
from interscity.hospital_domain import ActuatorCommandRequest

logger = configure_structured_logger("interscity.actuator_controller")


class ActuatorDatabase:
    """Persistência de recursos atuadores e histórico de comandos."""

    def __init__(self, db_path: str):
        self.db_path = db_path
        os.makedirs(os.path.dirname(db_path) or ".", exist_ok=True)
        self._lock = threading.Lock()
        self.conn = sqlite3.connect(db_path, check_same_thread=False, timeout=30.0)
        self.conn.row_factory = sqlite3.Row
        self._init_schema()

    def _init_schema(self) -> None:
        with self._lock:
            cur = self.conn.cursor()
            cur.execute("PRAGMA journal_mode=WAL;")
            cur.execute("PRAGMA synchronous=NORMAL;")
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS actuator_resources (
                    uuid TEXT PRIMARY KEY,
                    capabilities_json TEXT NOT NULL,
                    status TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                )
                """
            )
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS actuator_commands (
                    id TEXT PRIMARY KEY,
                    uuid TEXT NOT NULL,
                    capability TEXT NOT NULL,
                    value_json TEXT NOT NULL,
                    status TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                )
                """
            )
            self.conn.commit()

    def close(self) -> None:
        with self._lock:
            self.conn.close()

    def upsert_resource(self, res_uuid: str, capabilities: List[str], status: str) -> None:
        now = datetime.now(timezone.utc).isoformat()
        with self._lock:
            cur = self.conn.cursor()
            cur.execute(
                """
                INSERT INTO actuator_resources (uuid, capabilities_json, status, updated_at)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(uuid) DO UPDATE SET
                    capabilities_json = excluded.capabilities_json,
                    status = excluded.status,
                    updated_at = excluded.updated_at
                """,
                (res_uuid, json.dumps(capabilities), status, now),
            )
            self.conn.commit()

    def create_command(self, res_uuid: str, capability: str, value) -> dict:
        cmd_id = str(uuid_lib.uuid4())
        now = datetime.now(timezone.utc).isoformat()
        with self._lock:
            cur = self.conn.cursor()
            cur.execute(
                """
                INSERT INTO actuator_commands (id, uuid, capability, value_json, status, created_at, updated_at)
                VALUES (?, ?, ?, ?, 'pending', ?, ?)
                """,
                (cmd_id, res_uuid, capability, json.dumps(value), now, now),
            )
            self.conn.commit()
        return {
            "id": cmd_id,
            "uuid": res_uuid,
            "capability": capability,
            "value": value,
            "status": "pending",
            "created_at": now,
            "updated_at": now,
        }

    def update_command_status(self, cmd_id: str, status: str) -> None:
        now = datetime.now(timezone.utc).isoformat()
        with self._lock:
            cur = self.conn.cursor()
            cur.execute("UPDATE actuator_commands SET status = ?, updated_at = ? WHERE id = ?", (status, now, cmd_id))
            self.conn.commit()

    def list_commands(self, limit: int = 100) -> List[dict]:
        with self._lock:
            cur = self.conn.cursor()
            cur.execute("SELECT * FROM actuator_commands ORDER BY created_at DESC LIMIT ?", (limit,))
            return [
                {
                    "id": r["id"],
                    "uuid": r["uuid"],
                    "capability": r["capability"],
                    "value": json.loads(r["value_json"]),
                    "status": r["status"],
                    "created_at": r["created_at"],
                    "updated_at": r["updated_at"],
                }
                for r in cur.fetchall()
            ]


def create_app(db_path: str = ACTUATOR_DB_PATH, enable_amqp: bool = True) -> FastAPI:
    db = ActuatorDatabase(db_path)
    telemetry = ServiceTelemetry("actuator-controller")
    amqp = InterSCityAMQPClient() if enable_amqp else None

    async def handle_resource_event(message: AbstractIncomingMessage) -> None:
        async with message.process(requeue=False):
            telemetry.inc_amqp("consumed")
            try:
                body = json.loads(message.body.decode("utf-8"))
                if body.get("uuid"):
                    db.upsert_resource(body["uuid"], body.get("capabilities", []), body.get("status", "active"))
                telemetry.inc_amqp("acked")
            except Exception as exc:
                telemetry.inc_amqp("nacked")
                logger.warning("Erro ao registrar atuador via AMQP: %s", exc)

    async def handle_command_status(message: AbstractIncomingMessage) -> None:
        async with message.process(requeue=False):
            telemetry.inc_amqp("consumed")
            try:
                body = json.loads(message.body.decode("utf-8"))
                if body.get("command_id") and body.get("status"):
                    db.update_command_status(body["command_id"], body["status"])
                    telemetry.inc_db("writes")
                telemetry.inc_amqp("acked")
            except Exception as exc:
                telemetry.inc_amqp("nacked")
                logger.warning("Erro ao atualizar status do comando: %s", exc)

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        if amqp:
            try:
                await amqp.connect()
                await amqp.subscribe(EXCHANGE_RESOURCE_CREATE, QUEUE_ACTUATOR_RESOURCE_CREATE, "#.actuator.#", handle_resource_event)
                await amqp.subscribe(EXCHANGE_RESOURCE_UPDATE, QUEUE_ACTUATOR_RESOURCE_UPDATE, "#.actuator.#", handle_resource_event)
                await amqp.subscribe(EXCHANGE_ACTUATE_STATUS, QUEUE_ACTUATOR_COMMAND_STATUS, "#", handle_command_status)
            except Exception as exc:
                logger.warning("AMQP indisponível no startup do Actuator Controller: %s", exc)
        yield
        if amqp:
            await amqp.close()
        db.close()

    app = FastAPI(title="InterSCity Actuator Controller", version="0.2.1-hospital", lifespan=lifespan)
    app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

    @app.get("/health")
    def health():
        return {"status": "healthy", "service": "actuator-controller", "amqp_connected": bool(amqp and amqp.connection and not amqp.connection.is_closed)}

    @app.get("/metrics")
    def metrics_endpoint():
        return Response(content=telemetry.prometheus_text(), media_type="text/plain")

    @app.get("/metrics/json")
    def metrics_json():
        return telemetry.snapshot()

    @app.post("/commands")
    async def create_commands(payload: ActuatorCommandRequest, _user: dict = Depends(require_auth)):
        t0 = telemetry.record_start()
        created = []
        try:
            for item in payload.data:
                for cap_name, value in item.capabilities.items():
                    cmd = db.create_command(item.uuid, cap_name, value)
                    telemetry.inc_db("writes")
                    created.append(cmd)
                    if amqp and amqp.channel and not amqp.channel.is_closed:
                        await amqp.publish(
                            EXCHANGE_ACTUATE_CREATE,
                            f"{item.uuid}.{cap_name}",
                            {"command_id": cmd["id"], "uuid": item.uuid, "capability": cap_name, "value": value},
                        )
                        telemetry.inc_amqp("published")
            telemetry.record_end(t0, True)
            return {"success": created, "failure": []}
        except Exception as exc:
            telemetry.record_end(t0, False)
            raise HTTPException(status_code=500, detail=str(exc)) from exc

    @app.get("/commands")
    def list_commands(limit: int = 100):
        t0 = telemetry.record_start()
        cmds = db.list_commands(limit=limit)
        telemetry.inc_db("reads")
        telemetry.record_end(t0, True)
        return {"commands": cmds}

    return app


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="InterSCity Actuator Controller")
    parser.add_argument("--port", type=int, default=8005)
    parser.add_argument("--db-path", type=str, default=ACTUATOR_DB_PATH)
    args = parser.parse_args()
    uvicorn.run(create_app(db_path=args.db_path), host="0.0.0.0", port=args.port, log_level="warning")
