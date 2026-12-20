"""InterSCity Resource Discoverer — Descoberta distribuída por capacidades, atributos e contexto."""

import argparse
import math
from contextlib import asynccontextmanager
from typing import Dict, List, Optional

import httpx
import uvicorn
from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.middleware.cors import CORSMiddleware

from interscity.common.config import CATALOG_URL, COLLECTOR_URL
from interscity.common.metrics import ServiceTelemetry
from interscity.common.security import configure_structured_logger

logger = configure_structured_logger("interscity.resource_discoverer")


def _haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    r = 6371.0
    dlat = math.radians(lat2 - lat1)
    dlon = math.radians(lon2 - lon1)
    a = math.sin(dlat / 2) ** 2 + math.cos(math.radians(lat1)) * math.cos(math.radians(lat2)) * math.sin(dlon / 2) ** 2
    return 2 * r * math.asin(math.sqrt(a))


def create_app(catalog_url: str = CATALOG_URL, collector_url: str = COLLECTOR_URL) -> FastAPI:
    telemetry = ServiceTelemetry("resource-discoverer")
    http_client: httpx.AsyncClient | None = None

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        nonlocal http_client
        http_client = httpx.AsyncClient(timeout=5.0)
        yield
        if http_client:
            await http_client.aclose()

    app = FastAPI(title="InterSCity Resource Discoverer", version="0.2.1-hospital", lifespan=lifespan)
    app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

    @app.get("/health")
    def health():
        return {"status": "healthy", "service": "resource-discoverer"}

    @app.get("/metrics")
    def metrics_endpoint():
        return Response(content=telemetry.prometheus_text(), media_type="text/plain")

    @app.get("/metrics/json")
    def metrics_json():
        return telemetry.snapshot()

    @app.get("/resources")
    async def discover_resources(
        request: Request,
        capability: Optional[str] = None,
        status: Optional[str] = None,
        lat: Optional[float] = None,
        lon: Optional[float] = None,
        radius: Optional[float] = None,
        limit: int = 100,
    ):
        """Descobre recursos combinando Resource Cataloguer (metadados) e Data Collector (último valor)."""
        t0 = telemetry.record_start()
        try:
            cat_params: Dict[str, str | int] = {"limit": limit}
            if capability:
                cat_params["capability"] = capability
            if status:
                cat_params["status"] = status

            cat_resp = await http_client.get(f"{catalog_url}/resources", params=cat_params)
            if cat_resp.status_code >= 400:
                telemetry.record_end(t0, False)
                raise HTTPException(status_code=502, detail="Falha ao consultar Resource Cataloguer")
            resources: List[dict] = cat_resp.json().get("resources", [])

            # Filtro geográfico (lat/lon/radius em km)
            if lat is not None and lon is not None and radius is not None:
                resources = [
                    r for r in resources
                    if _haversine_km(lat, lon, float(r.get("lat", 0)), float(r.get("lon", 0))) <= radius
                ]

            # Filtros dinâmicos de contexto (<cap>.gte, <cap>.lte, <cap>.eq)
            range_filters = []
            for key, val in request.query_params.items():
                if "." in key:
                    cap_name, op = key.rsplit(".", 1)
                    if op in ("gte", "lte", "eq"):
                        range_filters.append((cap_name, op, val))

            if range_filters:
                col_resp = await http_client.get(f"{collector_url}/resources/data/last", params={"limit": 1000})
                last_map: Dict[tuple, float | str] = {}
                if col_resp.status_code == 200:
                    for item in col_resp.json().get("resources", []):
                        last_map[(item["uuid"], item["capability"])] = item.get("value")

                filtered = []
                for r in resources:
                    ok = True
                    for cap_name, op, raw_target in range_filters:
                        actual = last_map.get((r["uuid"], cap_name))
                        if actual is None:
                            ok = False
                            break
                        try:
                            target = float(raw_target)
                            actual_f = float(actual)
                            if op == "gte" and not (actual_f >= target):
                                ok = False
                            elif op == "lte" and not (actual_f <= target):
                                ok = False
                            elif op == "eq" and not (actual_f == target):
                                ok = False
                        except ValueError:
                            if op == "eq" and str(actual) != raw_target:
                                ok = False
                    if ok:
                        filtered.append(r)
                resources = filtered

            telemetry.record_end(t0, True)
            return {"resources": resources}
        except HTTPException:
            raise
        except Exception as exc:
            telemetry.record_end(t0, False)
            raise HTTPException(status_code=500, detail=str(exc)) from exc

    return app


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="InterSCity Resource Discoverer")
    parser.add_argument("--port", type=int, default=8004)
    parser.add_argument("--catalog-url", type=str, default=CATALOG_URL)
    parser.add_argument("--collector-url", type=str, default=COLLECTOR_URL)
    args = parser.parse_args()
    uvicorn.run(create_app(catalog_url=args.catalog_url, collector_url=args.collector_url), host="0.0.0.0", port=args.port, log_level="warning")
