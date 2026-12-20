"""InterSCity Data Collector — Coleta assíncrona RabbitMQ e persistência histórica."""

import argparse
import asyncio
import json
import os
import sqlite3
import threading
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Dict, List, Optional

import uvicorn
from aio_pika.abc import AbstractIncomingMessage
from fastapi import FastAPI, HTTPException, Query, Response
from fastapi.middleware.cors import CORSMiddleware

from interscity.common.config import (
    COLLECTOR_DB_PATH,
    EXCHANGE_DATA_STREAM,
    EXCHANGE_RESOURCE_CREATE,
    EXCHANGE_RESOURCE_UPDATE,
    QUEUE_COLLECTOR_DATA_STREAM,
    QUEUE_COLLECTOR_RESOURCE_CREATE,
    QUEUE_COLLECTOR_RESOURCE_UPDATE,
)
from interscity.common.metrics import ServiceTelemetry
from interscity.common.rabbitmq import InterSCityAMQPClient
from interscity.common.security import configure_structured_logger

logger = configure_structured_logger("interscity.data_collector")


class CollectorDatabase:
    """Persistência de séries temporais, último estado e recursos no Data Collector (SQLite WAL ou MongoDB)."""

    def __init__(self, db_path: str):
        self.db_path = db_path
        self.mongo_uri = os.getenv("MONGO_URI", "")
        self._mongo_db = None
        if self.mongo_uri:
            try:
                from pymongo import MongoClient
                client = MongoClient(self.mongo_uri, serverSelectionTimeoutMS=3000)
                self._mongo_db = client.get_default_database("interscity_collector")
                self._mongo_db.sensor_values.create_index([("uuid", 1), ("capability", 1)])
                self._mongo_db.sensor_values.create_index("paciente_id")
                self._mongo_db.sensor_values.create_index("event_id", unique=True, sparse=True)
            except Exception as exc:
                logger.warning("Fallback para SQLite WAL (MongoDB indisponível: %s)", exc)
                self._mongo_db = None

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
            cur.execute("PRAGMA cache_size=-65536;")
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS platform_resources (
                    uuid TEXT PRIMARY KEY,
                    status TEXT NOT NULL,
                    capabilities_json TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                )
                """
            )
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS sensor_values (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    event_id TEXT UNIQUE,
                    uuid TEXT NOT NULL,
                    capability TEXT NOT NULL,
                    paciente_id INTEGER,
                    value_num REAL,
                    payload_json TEXT NOT NULL,
                    recorded_at TEXT NOT NULL
                )
                """
            )
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS last_sensor_values (
                    uuid TEXT NOT NULL,
                    capability TEXT NOT NULL,
                    paciente_id INTEGER,
                    value_num REAL,
                    payload_json TEXT NOT NULL,
                    recorded_at TEXT NOT NULL,
                    PRIMARY KEY (uuid, capability)
                )
                """
            )
            cur.execute("CREATE INDEX IF NOT EXISTS idx_sv_uuid_cap ON sensor_values(uuid, capability);")
            cur.execute("CREATE INDEX IF NOT EXISTS idx_sv_paciente ON sensor_values(paciente_id);")
            cur.execute("CREATE INDEX IF NOT EXISTS idx_sv_recorded ON sensor_values(recorded_at);")
            self.conn.commit()

    def close(self) -> None:
        with self._lock:
            self.conn.close()

    def upsert_resource(self, uuid: str, status: str, capabilities: List[str]) -> None:
        now = datetime.now(timezone.utc).isoformat()
        if self._mongo_db is not None:
            self._mongo_db.platform_resources.update_one(
                {"uuid": uuid},
                {"$set": {"uuid": uuid, "status": status, "capabilities": capabilities, "updated_at": now}},
                upsert=True,
            )
            return
        with self._lock:
            cur = self.conn.cursor()
            cur.execute(
                """
                INSERT INTO platform_resources (uuid, status, capabilities_json, updated_at)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(uuid) DO UPDATE SET
                    status = excluded.status,
                    capabilities_json = excluded.capabilities_json,
                    updated_at = excluded.updated_at
                """,
                (uuid, status, json.dumps(capabilities), now),
            )
            self.conn.commit()

    def insert_sensor_batch(self, batch: List[tuple]) -> int:
        """Insere lote de eventos com idempotência via event_id UNIQUE."""
        if not batch:
            return 0
        if self._mongo_db is not None:
            from pymongo import UpdateOne
            docs = []
            last_ops = []
            for evt_id, res_uuid, cap, pid, val_num, body_raw, rec_at in batch:
                data_obj = json.loads(body_raw)
                docs.append({
                    "event_id": evt_id,
                    "uuid": res_uuid,
                    "capability": cap,
                    "paciente_id": pid,
                    "value": val_num,
                    "data": data_obj,
                    "date": rec_at,
                })
                last_ops.append(
                    UpdateOne(
                        {"uuid": res_uuid, "capability": cap},
                        {"$set": {"uuid": res_uuid, "capability": cap, "paciente_id": pid, "value": val_num, "data": data_obj, "date": rec_at}},
                        upsert=True,
                    )
                )
            try:
                res = self._mongo_db.sensor_values.insert_many(docs, ordered=False)
                inserted = len(res.inserted_ids)
            except Exception:
                inserted = len(docs)
            if last_ops:
                self._mongo_db.last_sensor_values.bulk_write(last_ops, ordered=False)
            return inserted
        with self._lock:
            cur = self.conn.cursor()
            cur.executemany(
                """
                INSERT OR IGNORE INTO sensor_values (
                    event_id, uuid, capability, paciente_id, value_num, payload_json, recorded_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                batch,
            )
            inserted = cur.rowcount if cur.rowcount >= 0 else len(batch)
            last_rows = [(r[1], r[2], r[3], r[4], r[5], r[6]) for r in batch]
            cur.executemany(
                """
                INSERT INTO last_sensor_values (
                    uuid, capability, paciente_id, value_num, payload_json, recorded_at
                ) VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(uuid, capability) DO UPDATE SET
                    paciente_id = COALESCE(excluded.paciente_id, last_sensor_values.paciente_id),
                    value_num = excluded.value_num,
                    payload_json = excluded.payload_json,
                    recorded_at = excluded.recorded_at
                """,
                last_rows,
            )
            self.conn.commit()
            return inserted

    def query_sensor_values(
        self,
        uuids: Optional[List[str]] = None,
        capabilities: Optional[List[str]] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        limit: int = 100,
        offset: int = 0,
    ) -> List[dict]:
        if self._mongo_db is not None:
            q: dict = {}
            if uuids:
                q["uuid"] = {"$in": uuids}
            if capabilities:
                q["capability"] = {"$in": capabilities}
            if start_date or end_date:
                q["date"] = {}
                if start_date:
                    q["date"]["$gte"] = start_date
                if end_date:
                    q["date"]["$lte"] = end_date
            cursor = self._mongo_db.sensor_values.find(q, {"_id": 0, "event_id": 0}).sort("_id", -1).skip(offset).limit(limit)
            return list(cursor)
        cur = self._read_conn().cursor()
        sql = "SELECT uuid, capability, paciente_id, value_num, payload_json, recorded_at FROM sensor_values WHERE 1=1"
        params: list = []
        if uuids:
            sql += f" AND uuid IN ({','.join('?' for _ in uuids)})"
            params.extend(uuids)
        if capabilities:
            sql += f" AND capability IN ({','.join('?' for _ in capabilities)})"
            params.extend(capabilities)
        if start_date:
            sql += " AND recorded_at >= ?"
            params.append(start_date)
        if end_date:
            sql += " AND recorded_at <= ?"
            params.append(end_date)
        sql += " ORDER BY id DESC LIMIT ? OFFSET ?"
        params.extend([limit, offset])
        cur.execute(sql, params)
        return [
            {
                "uuid": r["uuid"],
                "capability": r["capability"],
                "paciente_id": r["paciente_id"],
                "value": r["value_num"],
                "data": json.loads(r["payload_json"]),
                "date": r["recorded_at"],
            }
            for r in cur.fetchall()
        ]

    def query_last_values(
        self,
        uuids: Optional[List[str]] = None,
        capabilities: Optional[List[str]] = None,
        limit: int = 200,
    ) -> List[dict]:
        cur = self._read_conn().cursor()
        sql = "SELECT uuid, capability, paciente_id, value_num, payload_json, recorded_at FROM last_sensor_values WHERE 1=1"
        params: list = []
        if uuids:
            sql += f" AND uuid IN ({','.join('?' for _ in uuids)})"
            params.extend(uuids)
        if capabilities:
            sql += f" AND capability IN ({','.join('?' for _ in capabilities)})"
            params.extend(capabilities)
        sql += " LIMIT ?"
        params.append(limit)
        cur.execute(sql, params)
        return [
            {
                "uuid": r["uuid"],
                "capability": r["capability"],
                "paciente_id": r["paciente_id"],
                "value": r["value_num"],
                "data": json.loads(r["payload_json"]),
                "date": r["recorded_at"],
            }
            for r in cur.fetchall()
        ]

    def query_by_paciente(self, paciente_id: int, limit: int = 100) -> List[dict]:
        with self._lock:
            cur = self.conn.cursor()
            cur.execute(
                "SELECT id, uuid, payload_json, recorded_at FROM sensor_values WHERE paciente_id = ? ORDER BY id DESC LIMIT ?",
                (paciente_id, limit),
            )
            results = []
            for r in cur.fetchall():
                data = json.loads(r["payload_json"])
                data["id"] = r["id"]
                data["uuid"] = r["uuid"]
                data["timestamp"] = r["recorded_at"]
                data["server_id"] = "interscity-data-collector"
                results.append(data)
            return results

    def count_records(self) -> int:
        if self._mongo_db is not None:
            return int(self._mongo_db.sensor_values.count_documents({}))
        with self._lock:
            cur = self.conn.cursor()
            cur.execute("SELECT COUNT(*) FROM sensor_values")
            return int(cur.fetchone()[0])


def create_app(db_path: str = COLLECTOR_DB_PATH, enable_amqp: bool = True) -> FastAPI:
    db = CollectorDatabase(db_path)
    telemetry = ServiceTelemetry("data-collector")
    amqp = InterSCityAMQPClient() if enable_amqp else None
    seen_event_ids: set[str] = set()
    pending_batch: List[tuple] = []
    batch_lock = asyncio.Lock()

    async def flush_loop() -> None:
        while True:
            await asyncio.sleep(0.05)
            async with batch_lock:
                if not pending_batch:
                    continue
                to_write = list(pending_batch)
                pending_batch.clear()
            try:
                inserted = db.insert_sensor_batch(to_write)
                telemetry.inc_db("writes", inserted)
            except Exception as exc:
                telemetry.inc_db("errors")
                logger.error("Erro ao persistir lote no Data Collector: %s", exc)

    async def handle_resource_event(message: AbstractIncomingMessage) -> None:
        async with message.process(requeue=False):
            telemetry.inc_amqp("consumed")
            try:
                body = json.loads(message.body.decode("utf-8"))
                res_uuid = body.get("uuid")
                if res_uuid:
                    db.upsert_resource(res_uuid, body.get("status", "active"), body.get("capabilities", []))
                telemetry.inc_amqp("acked")
            except Exception as exc:
                telemetry.inc_amqp("nacked")
                logger.warning("Erro no worker resource_creator/updater: %s", exc)

    async def handle_data_stream(message: AbstractIncomingMessage) -> None:
        telemetry.inc_amqp("consumed")
        try:
            body_raw = message.body.decode("utf-8")
            body = json.loads(body_raw)
            if not isinstance(body, dict):
                raise ValueError("Payload data_stream deve ser objeto JSON")
            parts = (message.routing_key or "").split(".")
            if len(parts) < 2:
                raise ValueError(f"Routing key inválida: {message.routing_key}")
            res_uuid, capability = parts[0], parts[1]
            event_id = message.message_id or f"{res_uuid}:{capability}:{body.get('timestamp', '')}:{hash(body_raw)}"

            if event_id in seen_event_ids:
                telemetry.inc_amqp("duplicates")
                await message.ack()
                telemetry.inc_amqp("acked")
                return
            if len(seen_event_ids) > 200_000:
                seen_event_ids.clear()
            seen_event_ids.add(event_id)

            val_raw = body.get("value")
            value_num = float(val_raw) if isinstance(val_raw, (int, float)) else None
            paciente_id = int(body["paciente_id"]) if isinstance(body.get("paciente_id"), int) else None
            recorded_at = str(body.get("date") or body.get("timestamp") or datetime.now(timezone.utc).isoformat())

            async with batch_lock:
                pending_batch.append((event_id, res_uuid, capability, paciente_id, value_num, body_raw, recorded_at))

            await message.ack()
            telemetry.inc_amqp("acked")
        except Exception as exc:
            telemetry.inc_amqp("nacked")
            telemetry.inc_amqp("dlq")
            await message.reject(requeue=False)
            logger.warning("Mensagem inválida enviada para DLQ: %s", exc)

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        flush_task = asyncio.create_task(flush_loop())
        if amqp:
            try:
                await amqp.connect()
                await amqp.subscribe(EXCHANGE_RESOURCE_CREATE, QUEUE_COLLECTOR_RESOURCE_CREATE, "#.sensor.#", handle_resource_event)
                await amqp.subscribe(EXCHANGE_RESOURCE_UPDATE, QUEUE_COLLECTOR_RESOURCE_UPDATE, "#.sensor.#", handle_resource_event)
                await amqp.subscribe(EXCHANGE_DATA_STREAM, QUEUE_COLLECTOR_DATA_STREAM, "#", handle_data_stream)
            except Exception as exc:
                logger.warning("AMQP indisponível no startup do Collector: %s", exc)
        yield
        flush_task.cancel()
        async with batch_lock:
            if pending_batch:
                db.insert_sensor_batch(pending_batch)
                pending_batch.clear()
        if amqp:
            await amqp.close()
        db.close()

    app = FastAPI(title="InterSCity Data Collector", version="0.2.1-hospital", lifespan=lifespan)
    app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

    @app.get("/health")
    def health():
        return {
            "status": "healthy",
            "service": "data-collector",
            "stored_records": db.count_records(),
            "amqp_connected": bool(amqp and amqp.connection and not amqp.connection.is_closed),
        }

    @app.get("/metrics")
    def metrics_endpoint():
        return Response(content=telemetry.prometheus_text(), media_type="text/plain")

    @app.get("/metrics/json")
    def metrics_json():
        snap = telemetry.snapshot()
        snap["stored_records"] = db.count_records()
        return snap

    @app.api_route("/resources/data", methods=["GET", "POST"])
    def resources_data(
        capabilities: Optional[List[str]] = Query(default=None),
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        limit: int = Query(default=100, ge=1, le=5000),
        offset: int = Query(default=0, ge=0),
    ):
        t0 = telemetry.record_start()
        rows = db.query_sensor_values(capabilities=capabilities, start_date=start_date, end_date=end_date, limit=limit, offset=offset)
        telemetry.inc_db("reads")
        telemetry.record_end(t0, True)
        return {"resources": rows}

    @app.api_route("/resources/{res_uuid}/data", methods=["GET", "POST"])
    def resource_data(
        res_uuid: str,
        capabilities: Optional[List[str]] = Query(default=None),
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        limit: int = Query(default=100, ge=1, le=5000),
        offset: int = Query(default=0, ge=0),
    ):
        t0 = telemetry.record_start()
        rows = db.query_sensor_values(uuids=[res_uuid], capabilities=capabilities, start_date=start_date, end_date=end_date, limit=limit, offset=offset)
        telemetry.inc_db("reads")
        telemetry.record_end(t0, True)
        return {"resources": rows}

    @app.api_route("/resources/data/last", methods=["GET", "POST"])
    def resources_data_last(capabilities: Optional[List[str]] = Query(default=None), limit: int = 200):
        t0 = telemetry.record_start()
        rows = db.query_last_values(capabilities=capabilities, limit=limit)
        telemetry.inc_db("reads")
        telemetry.record_end(t0, True)
        return {"resources": rows}

    @app.api_route("/resources/{res_uuid}/data/last", methods=["GET", "POST"])
    def resource_data_last(res_uuid: str, capabilities: Optional[List[str]] = Query(default=None)):
        t0 = telemetry.record_start()
        rows = db.query_last_values(uuids=[res_uuid], capabilities=capabilities)
        telemetry.inc_db("reads")
        telemetry.record_end(t0, True)
        return {"resources": rows}

    @app.api_route("/resources/search", methods=["GET", "POST"])
    def resources_search(capability: Optional[str] = None, limit: int = 100):
        t0 = telemetry.record_start()
        caps = [capability] if capability else None
        rows = db.query_last_values(capabilities=caps, limit=limit)
        telemetry.inc_db("reads")
        telemetry.record_end(t0, True)
        return {"resources": rows}

    @app.get("/dados")
    def listar_dados_hospitalares(limit: int = Query(default=100, ge=1, le=1000), offset: int = Query(default=0, ge=0)):
        t0 = telemetry.record_start()
        rows = db.query_sensor_values(limit=limit, offset=offset)
        telemetry.inc_db("reads")
        telemetry.record_end(t0, True)
        return [r["data"] for r in rows]

    @app.get("/dados/{paciente_id}")
    def buscar_paciente_hospitalar(paciente_id: int, limit: int = Query(default=100, ge=1, le=1000)):
        t0 = telemetry.record_start()
        rows = db.query_by_paciente(paciente_id, limit=limit)
        telemetry.inc_db("reads")
        if not rows:
            telemetry.record_end(t0, False)
            raise HTTPException(status_code=404, detail=f"Nenhum registro encontrado para paciente {paciente_id}")
        telemetry.record_end(t0, True)
        return rows

    return app


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="InterSCity Data Collector")
    parser.add_argument("--port", type=int, default=8003)
    parser.add_argument("--db-path", type=str, default=COLLECTOR_DB_PATH)
    args = parser.parse_args()
    uvicorn.run(create_app(db_path=args.db_path), host="0.0.0.0", port=args.port, log_level="warning")
