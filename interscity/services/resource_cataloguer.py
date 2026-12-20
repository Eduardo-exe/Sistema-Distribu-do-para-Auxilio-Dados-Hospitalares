"""InterSCity Resource Cataloguer — Catálogo de recursos e capacidades hospitalares."""

import argparse
import json
import os
import sqlite3
import threading
import uuid as uuid_lib
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import List, Optional

import uvicorn
from aio_pika.abc import AbstractIncomingMessage
from fastapi import Depends, FastAPI, HTTPException, Query, Response
from fastapi.middleware.cors import CORSMiddleware

from interscity.common.config import (
    CATALOG_DB_PATH,
    EXCHANGE_DATA_STREAM,
    EXCHANGE_RESOURCE_CREATE,
    EXCHANGE_RESOURCE_UPDATE,
    QUEUE_CATALOG_LOCATION_UPDATE,
)
from interscity.common.metrics import ServiceTelemetry
from interscity.common.rabbitmq import InterSCityAMQPClient
from interscity.common.security import configure_structured_logger, require_auth
from interscity.hospital_domain import (
    HOSPITAL_CAPABILITIES,
    CapabilityCreate,
    ResourceCreate,
    ResourceUpdate,
)

logger = configure_structured_logger("interscity.resource_cataloguer")


class CatalogDatabase:
    """Persistência relacional para capacidades e recursos do catálogo (PostgreSQL ou SQLite WAL)."""

    def __init__(self, db_path: str):
        self.db_path = db_path
        self.postgres_dsn = os.getenv("POSTGRES_DSN", "")
        self._pg_conn = None
        if self.postgres_dsn:
            try:
                import psycopg
                self._pg_conn = psycopg.connect(self.postgres_dsn, autocommit=True)
            except Exception as exc:
                logger.warning("Fallback para SQLite WAL no Cataloguer (PostgreSQL indisponível: %s)", exc)
                self._pg_conn = None

        os.makedirs(os.path.dirname(db_path) or ".", exist_ok=True)
        self._lock = threading.Lock()
        self._local = threading.local()
        self.conn = sqlite3.connect(db_path, check_same_thread=False, timeout=30.0)
        self.conn.row_factory = sqlite3.Row
        self._init_schema()

    def _read_conn(self) -> sqlite3.Connection:
        c = getattr(self._local, "conn", None)
        if c is None:
            c = sqlite3.connect(self.db_path, check_same_thread=False, timeout=30.0)
            c.row_factory = sqlite3.Row
            c.execute("PRAGMA query_only=ON;")
            self._local.conn = c
        return c

    def _init_schema(self) -> None:
        with self._lock:
            cur = self.conn.cursor()
            cur.execute("PRAGMA journal_mode=WAL;")
            cur.execute("PRAGMA synchronous=NORMAL;")
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS capabilities (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    name TEXT UNIQUE NOT NULL,
                    capability_type TEXT NOT NULL,
                    description TEXT NOT NULL DEFAULT '',
                    created_at TEXT NOT NULL
                )
                """
            )
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS resources (
                    uuid TEXT PRIMARY KEY,
                    description TEXT NOT NULL,
                    capabilities_json TEXT NOT NULL,
                    capability_types_json TEXT NOT NULL,
                    status TEXT NOT NULL,
                    lat REAL NOT NULL,
                    lon REAL NOT NULL,
                    collect_interval INTEGER,
                    uri TEXT,
                    metadata_json TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                )
                """
            )
            cur.execute("CREATE INDEX IF NOT EXISTS idx_res_status ON resources(status);")
            now = datetime.now(timezone.utc).isoformat()
            for cap in HOSPITAL_CAPABILITIES:
                cur.execute(
                    """
                    INSERT OR IGNORE INTO capabilities (name, capability_type, description, created_at)
                    VALUES (?, ?, ?, ?)
                    """,
                    (cap["name"], cap["capability_type"], cap["description"], now),
                )
            self.conn.commit()

    def close(self) -> None:
        with self._lock:
            self.conn.close()

    def list_capabilities(self, cap_type: Optional[str] = None) -> List[dict]:
        with self._lock:
            cur = self.conn.cursor()
            if cap_type:
                cur.execute("SELECT * FROM capabilities WHERE capability_type = ? ORDER BY name", (cap_type,))
            else:
                cur.execute("SELECT * FROM capabilities ORDER BY name")
            return [dict(r) for r in cur.fetchall()]

    def get_capability(self, name: str) -> Optional[dict]:
        with self._lock:
            cur = self.conn.cursor()
            cur.execute("SELECT * FROM capabilities WHERE name = ?", (name,))
            row = cur.fetchone()
            return dict(row) if row else None

    def create_capability(self, cap: CapabilityCreate) -> dict:
        now = datetime.now(timezone.utc).isoformat()
        with self._lock:
            cur = self.conn.cursor()
            cur.execute(
                "INSERT INTO capabilities (name, capability_type, description, created_at) VALUES (?, ?, ?, ?)",
                (cap.name, cap.capability_type, cap.description, now),
            )
            self.conn.commit()
        return {"name": cap.name, "capability_type": cap.capability_type, "description": cap.description, "created_at": now}

    def update_capability(self, name: str, description: str) -> Optional[dict]:
        with self._lock:
            cur = self.conn.cursor()
            cur.execute("UPDATE capabilities SET description = ? WHERE name = ?", (description, name))
            self.conn.commit()
            if cur.rowcount == 0:
                return None
        return self.get_capability(name)

    def delete_capability(self, name: str) -> bool:
        with self._lock:
            cur = self.conn.cursor()
            cur.execute("DELETE FROM capabilities WHERE name = ?", (name,))
            self.conn.commit()
            return cur.rowcount > 0

    def _resolve_types(self, cap_names: List[str]) -> List[str]:
        if not cap_names:
            return []
        placeholders = ",".join("?" for _ in cap_names)
        cur = self.conn.cursor()
        cur.execute(f"SELECT DISTINCT capability_type FROM capabilities WHERE name IN ({placeholders})", cap_names)
        types = [r[0] for r in cur.fetchall()]
        return types or ["sensor"]

    @staticmethod
    def _row_to_resource(row: sqlite3.Row) -> dict:
        return {
            "uuid": row["uuid"],
            "description": row["description"],
            "capabilities": json.loads(row["capabilities_json"]),
            "capability_types": json.loads(row["capability_types_json"]),
            "status": row["status"],
            "lat": row["lat"],
            "lon": row["lon"],
            "collect_interval": row["collect_interval"],
            "uri": row["uri"],
            "metadata": json.loads(row["metadata_json"]),
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
        }

    def create_resource(self, payload: ResourceCreate) -> dict:
        res_uuid = payload.uuid or str(uuid_lib.uuid4())
        now = datetime.now(timezone.utc).isoformat()
        with self._lock:
            cap_types = self._resolve_types(payload.capabilities)
            cur = self.conn.cursor()
            cur.execute(
                """
                INSERT INTO resources (
                    uuid, description, capabilities_json, capability_types_json,
                    status, lat, lon, collect_interval, uri, metadata_json,
                    created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    res_uuid,
                    payload.description,
                    json.dumps(payload.capabilities),
                    json.dumps(cap_types),
                    payload.status,
                    payload.lat,
                    payload.lon,
                    payload.collect_interval,
                    payload.uri,
                    json.dumps(payload.metadata),
                    now,
                    now,
                ),
            )
            self.conn.commit()
        return {
            "uuid": res_uuid,
            "description": payload.description,
            "capabilities": payload.capabilities,
            "capability_types": cap_types,
            "status": payload.status,
            "lat": payload.lat,
            "lon": payload.lon,
            "collect_interval": payload.collect_interval,
            "uri": payload.uri,
            "metadata": payload.metadata,
            "created_at": now,
            "updated_at": now,
        }

    def get_resource(self, res_uuid: str) -> Optional[dict]:
        with self._lock:
            cur = self.conn.cursor()
            cur.execute("SELECT * FROM resources WHERE uuid = ?", (res_uuid,))
            row = cur.fetchone()
            return self._row_to_resource(row) if row else None

    def list_resources(
        self,
        capability: Optional[str] = None,
        cap_type: Optional[str] = None,
        status_filter: Optional[str] = None,
        limit: int = 100,
        offset: int = 0,
    ) -> List[dict]:
        cur = self._read_conn().cursor()
        sql = "SELECT * FROM resources WHERE 1=1"
        params: list = []
        if status_filter:
            sql += " AND status = ?"
            params.append(status_filter)
        if capability:
            sql += " AND capabilities_json LIKE ?"
            params.append(f'%"{capability}"%')
        if cap_type:
            sql += " AND capability_types_json LIKE ?"
            params.append(f'%"{cap_type}"%')
        sql += " ORDER BY created_at DESC LIMIT ? OFFSET ?"
        params.extend([limit, offset])
        cur.execute(sql, params)
        return [self._row_to_resource(r) for r in cur.fetchall()]

    def update_resource(self, res_uuid: str, patch: ResourceUpdate) -> Optional[dict]:
        existing = self.get_resource(res_uuid)
        if not existing:
            return None
        now = datetime.now(timezone.utc).isoformat()
        updates = patch.model_dump(exclude_none=True)
        merged = {**existing, **updates, "updated_at": now}
        with self._lock:
            cap_types = self._resolve_types(merged["capabilities"])
            cur = self.conn.cursor()
            cur.execute(
                """
                UPDATE resources SET
                    description = ?, capabilities_json = ?, capability_types_json = ?,
                    status = ?, lat = ?, lon = ?, collect_interval = ?, uri = ?,
                    metadata_json = ?, updated_at = ?
                WHERE uuid = ?
                """,
                (
                    merged["description"],
                    json.dumps(merged["capabilities"]),
                    json.dumps(cap_types),
                    merged["status"],
                    merged["lat"],
                    merged["lon"],
                    merged["collect_interval"],
                    merged["uri"],
                    json.dumps(merged["metadata"]),
                    now,
                    res_uuid,
                ),
            )
            self.conn.commit()
        merged["capability_types"] = cap_types
        return merged


def build_resource_routing_key(resource: dict, updated_fields: Optional[List[str]] = None) -> str:
    """Constrói routing key oficial InterSCity: <uuid>[.sensor][.actuator][.<fields>]."""
    key = resource["uuid"]
    types = resource.get("capability_types", [])
    if "sensor" in types:
        key += ".sensor"
    if "actuator" in types:
        key += ".actuator"
    if updated_fields:
        key += "." + ".".join(updated_fields)
    return key


def create_app(db_path: str = CATALOG_DB_PATH, enable_amqp: bool = True) -> FastAPI:
    db = CatalogDatabase(db_path)
    telemetry = ServiceTelemetry("resource-cataloguer")
    amqp = InterSCityAMQPClient() if enable_amqp else None

    async def handle_location_update(message: AbstractIncomingMessage) -> None:
        async with message.process(requeue=False):
            telemetry.inc_amqp("consumed")
            try:
                parts = (message.routing_key or "").split(".")
                res_uuid = parts[0] if parts else ""
                body = json.loads(message.body.decode("utf-8"))
                loc = body.get("location") or {}
                if res_uuid and "lat" in loc and "lon" in loc:
                    db.update_resource(res_uuid, ResourceUpdate(lat=float(loc["lat"]), lon=float(loc["lon"])))
                telemetry.inc_amqp("acked")
            except Exception as exc:
                telemetry.inc_amqp("nacked")
                logger.warning("Erro ao atualizar localização via AMQP: %s", exc)

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        if amqp:
            try:
                await amqp.connect()
                await amqp.subscribe(
                    EXCHANGE_DATA_STREAM,
                    QUEUE_CATALOG_LOCATION_UPDATE,
                    "#.#.location",
                    handle_location_update,
                )
            except Exception as exc:
                logger.warning("AMQP indisponível no startup do Cataloguer: %s", exc)
        yield
        if amqp:
            await amqp.close()
        db.close()

    app = FastAPI(title="InterSCity Resource Cataloguer", version="0.2.1-hospital", lifespan=lifespan)
    app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

    @app.get("/health")
    def health():
        return {"status": "healthy", "service": "resource-cataloguer", "amqp_connected": bool(amqp and amqp.connection and not amqp.connection.is_closed)}

    @app.get("/metrics")
    def metrics_endpoint():
        return Response(content=telemetry.prometheus_text(), media_type="text/plain")

    @app.get("/metrics/json")
    def metrics_json():
        return telemetry.snapshot()

    @app.post("/resources", status_code=201)
    async def create_resource(payload: ResourceCreate, _user: dict = Depends(require_auth)):
        t0 = telemetry.record_start()
        try:
            existing = db.get_resource(payload.uuid) if payload.uuid else None
            if existing:
                raise HTTPException(status_code=422, detail="UUID já registrado no catálogo")
            resource = db.create_resource(payload)
            telemetry.inc_db("writes")
            if amqp and amqp.channel and not amqp.channel.is_closed:
                rk = build_resource_routing_key(resource)
                await amqp.publish(EXCHANGE_RESOURCE_CREATE, rk, resource)
                telemetry.inc_amqp("published")
            telemetry.record_end(t0, True)
            return {"data": resource}
        except HTTPException:
            telemetry.record_end(t0, False)
            raise
        except Exception as exc:
            telemetry.inc_db("errors")
            telemetry.record_end(t0, False)
            raise HTTPException(status_code=500, detail=str(exc)) from exc

    @app.get("/resources")
    def list_resources(
        capability: Optional[str] = None,
        status: Optional[str] = None,
        limit: int = Query(default=100, ge=1, le=5000),
        offset: int = Query(default=0, ge=0),
    ):
        t0 = telemetry.record_start()
        items = db.list_resources(capability=capability, status_filter=status, limit=limit, offset=offset)
        telemetry.inc_db("reads")
        telemetry.record_end(t0, True)
        return {"resources": items}

    @app.get("/resources/sensors")
    def list_sensors(limit: int = 100, offset: int = 0):
        t0 = telemetry.record_start()
        items = db.list_resources(cap_type="sensor", limit=limit, offset=offset)
        telemetry.inc_db("reads")
        telemetry.record_end(t0, True)
        return {"resources": items}

    @app.get("/resources/actuators")
    def list_actuators(limit: int = 100, offset: int = 0):
        t0 = telemetry.record_start()
        items = db.list_resources(cap_type="actuator", limit=limit, offset=offset)
        telemetry.inc_db("reads")
        telemetry.record_end(t0, True)
        return {"resources": items}

    @app.get("/resources/search")
    def search_resources(capability: Optional[str] = None, status: Optional[str] = None, limit: int = 100, offset: int = 0):
        t0 = telemetry.record_start()
        items = db.list_resources(capability=capability, status_filter=status, limit=limit, offset=offset)
        telemetry.inc_db("reads")
        telemetry.record_end(t0, True)
        return {"resources": items}

    @app.get("/resources/{res_uuid}")
    def get_resource(res_uuid: str):
        t0 = telemetry.record_start()
        res = db.get_resource(res_uuid)
        telemetry.inc_db("reads")
        if not res:
            telemetry.record_end(t0, False)
            raise HTTPException(status_code=404, detail="Recurso não encontrado")
        telemetry.record_end(t0, True)
        return {"data": res}

    @app.put("/resources/{res_uuid}")
    async def update_resource(res_uuid: str, patch: ResourceUpdate, _user: dict = Depends(require_auth)):
        t0 = telemetry.record_start()
        updated = db.update_resource(res_uuid, patch)
        if not updated:
            telemetry.record_end(t0, False)
            raise HTTPException(status_code=404, detail="Recurso não encontrado")
        telemetry.inc_db("writes")
        if amqp and amqp.channel and not amqp.channel.is_closed:
            fields = list(patch.model_dump(exclude_none=True).keys())
            rk = build_resource_routing_key(updated, fields)
            await amqp.publish(EXCHANGE_RESOURCE_UPDATE, rk, updated)
            telemetry.inc_amqp("published")
        telemetry.record_end(t0, True)
        return {"data": updated}

    @app.post("/capabilities", status_code=201)
    def create_capability(cap: CapabilityCreate, _user: dict = Depends(require_auth)):
        if db.get_capability(cap.name):
            raise HTTPException(status_code=422, detail="Capacidade já existe")
        return db.create_capability(cap)

    @app.get("/capabilities")
    def list_capabilities(capability_type: Optional[str] = None):
        return {"capabilities": db.list_capabilities(capability_type)}

    @app.get("/capabilities/{name}")
    def get_capability(name: str):
        cap = db.get_capability(name)
        if not cap:
            raise HTTPException(status_code=404, detail="Capacidade não encontrada")
        return cap

    @app.put("/capabilities/{name}")
    @app.patch("/capabilities/{name}")
    def update_capability(name: str, payload: dict, _user: dict = Depends(require_auth)):
        cap = db.update_capability(name, str(payload.get("description", "")))
        if not cap:
            raise HTTPException(status_code=404, detail="Capacidade não encontrada")
        return cap

    @app.delete("/capabilities/{name}")
    def delete_capability(name: str, _user: dict = Depends(require_auth)):
        if not db.delete_capability(name):
            raise HTTPException(status_code=404, detail="Capacidade não encontrada")
        return {"deleted": name}

    return app


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="InterSCity Resource Cataloguer")
    parser.add_argument("--port", type=int, default=8002)
    parser.add_argument("--db-path", type=str, default=CATALOG_DB_PATH)
    args = parser.parse_args()
    uvicorn.run(create_app(db_path=args.db_path), host="0.0.0.0", port=args.port, log_level="warning")
