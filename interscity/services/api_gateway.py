"""InterSCity API Gateway — Entrada centralizada com roteamento, escala horizontal e Circuit Breaker."""

import argparse
import itertools
import time
from contextlib import asynccontextmanager
from typing import Dict, List

import httpx
import uvicorn
from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.middleware.cors import CORSMiddleware

from interscity.common.config import (
    ACTUATOR_URL,
    ADAPTOR_BACKENDS,
    CATALOG_URL,
    COLLECTOR_BACKENDS,
    DISCOVERER_URL,
)
from interscity.common.metrics import ServiceTelemetry
from interscity.common.security import configure_structured_logger, create_access_token

logger = configure_structured_logger("interscity.api_gateway")


class BackendPool:
    """Pool round-robin com isolamento básico de falhas para instâncias horizontais."""

    def __init__(self, urls: List[str]):
        self.urls = urls
        self._cycle = itertools.cycle(urls)
        self.failures: Dict[str, int] = {u: 0 for u in urls}
        self.open_until: Dict[str, float] = {u: 0.0 for u in urls}

    def next_url(self) -> str:
        now = time.time()
        for _ in range(len(self.urls)):
            candidate = next(self._cycle)
            if self.open_until.get(candidate, 0.0) <= now:
                return candidate
        return self.urls[0]

    def mark_success(self, url: str) -> None:
        self.failures[url] = 0
        self.open_until[url] = 0.0

    def mark_failure(self, url: str) -> None:
        self.failures[url] = self.failures.get(url, 0) + 1
        if self.failures[url] >= 5:
            self.open_until[url] = time.time() + 5.0


def create_app(
    adaptor_urls: List[str] | None = None,
    catalog_url: str = CATALOG_URL,
    collector_urls: List[str] | None = None,
    discoverer_url: str = DISCOVERER_URL,
    actuator_url: str = ACTUATOR_URL,
) -> FastAPI:
    telemetry = ServiceTelemetry("api-gateway")
    adaptor_pool = BackendPool(adaptor_urls or ADAPTOR_BACKENDS)
    collector_pool = BackendPool(collector_urls or COLLECTOR_BACKENDS)
    http_client: httpx.AsyncClient | None = None

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        nonlocal http_client
        limits = httpx.Limits(max_connections=1000, max_keepalive_connections=400)
        http_client = httpx.AsyncClient(timeout=15.0, limits=limits)
        yield
        if http_client:
            await http_client.aclose()

    app = FastAPI(title="InterSCity API Gateway", version="0.2.1-hospital", lifespan=lifespan)
    app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

    async def _proxy(request: Request, target_base: str, subpath: str, pool: BackendPool | None = None) -> Response:
        t0 = telemetry.record_start()
        target_url = f"{target_base.rstrip('/')}/{subpath.lstrip('/')}"
        if request.url.query:
            target_url = f"{target_url}?{request.url.query}"
        body = await request.body()
        headers = {
            k: v for k, v in request.headers.items()
            if k.lower() not in ("host", "content-length")
        }
        try:
            resp = await http_client.request(
                method=request.method,
                url=target_url,
                content=body,
                headers=headers,
            )
            if pool:
                pool.mark_success(target_base)
            telemetry.record_end(t0, resp.status_code < 500)
            return Response(
                content=resp.content,
                status_code=resp.status_code,
                media_type=resp.headers.get("content-type", "application/json"),
                headers={"X-InterSCity-Backend": target_base},
            )
        except Exception as exc:
            if pool:
                pool.mark_failure(target_base)
            telemetry.record_end(t0, False)
            raise HTTPException(status_code=502, detail=f"Gateway error contacting {target_base}: {exc}") from exc

    @app.get("/")
    def root():
        return {
            "platform": "InterSCity Hospitalar",
            "version": "0.2.1-hospital",
            "docs": "/docs",
            "health": "/health",
            "endpoints": ["/adaptor", "/catalog", "/collector", "/discovery", "/actuator", "/dados"],
        }

    @app.get("/health")
    async def health():
        services = {
            "adaptor": adaptor_pool.urls,
            "catalog": catalog_url,
            "collector": collector_pool.urls,
            "discoverer": discoverer_url,
            "actuator": actuator_url,
        }
        return {"status": "healthy", "service": "api-gateway", "routes": services}

    @app.get("/metrics")
    def metrics_endpoint():
        return Response(content=telemetry.prometheus_text(), media_type="text/plain")

    @app.get("/metrics/json")
    def metrics_json():
        return telemetry.snapshot()

    @app.post("/auth/token")
    def issue_token(username: str = "medico_uti", role: str = "medico"):
        return {"access_token": create_access_token(username, role=role), "token_type": "bearer"}

    @app.api_route("/adaptor/{path:path}", methods=["GET", "POST", "PUT", "PATCH", "DELETE"])
    async def proxy_adaptor(request: Request, path: str):
        return await _proxy(request, adaptor_pool.next_url(), path, adaptor_pool)

    @app.api_route("/catalog/{path:path}", methods=["GET", "POST", "PUT", "PATCH", "DELETE"])
    async def proxy_catalog(request: Request, path: str):
        return await _proxy(request, catalog_url, path)

    @app.api_route("/collector/{path:path}", methods=["GET", "POST", "PUT", "PATCH", "DELETE"])
    async def proxy_collector(request: Request, path: str):
        return await _proxy(request, collector_pool.next_url(), path, collector_pool)

    @app.api_route("/discovery/{path:path}", methods=["GET", "POST"])
    async def proxy_discovery(request: Request, path: str):
        return await _proxy(request, discoverer_url, path)

    @app.api_route("/actuator/{path:path}", methods=["GET", "POST"])
    async def proxy_actuator(request: Request, path: str):
        return await _proxy(request, actuator_url, path)

    # Rotas de compatibilidade hospitalar direta via API Gateway
    @app.post("/dados")
    async def hospital_post_dados(request: Request):
        return await _proxy(request, adaptor_pool.next_url(), "dados", adaptor_pool)

    @app.get("/dados")
    async def hospital_get_dados(request: Request):
        return await _proxy(request, collector_pool.next_url(), "dados", collector_pool)

    @app.get("/dados/{paciente_id}")
    async def hospital_get_paciente(request: Request, paciente_id: int):
        return await _proxy(request, collector_pool.next_url(), f"dados/{paciente_id}", collector_pool)

    return app


app = create_app()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="InterSCity API Gateway")
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--workers", type=int, default=1)
    parser.add_argument("--ssl-certfile", type=str, default=None)
    parser.add_argument("--ssl-keyfile", type=str, default=None)
    parser.add_argument("--adaptor-backends", type=str, default=",".join(ADAPTOR_BACKENDS))
    parser.add_argument("--collector-backends", type=str, default=",".join(COLLECTOR_BACKENDS))
    args = parser.parse_args()
    import os
    os.environ["ADAPTOR_BACKENDS"] = args.adaptor_backends
    os.environ["COLLECTOR_BACKENDS"] = args.collector_backends
    ssl_kwargs = {}
    if args.ssl_certfile and args.ssl_keyfile:
        ssl_kwargs = {"ssl_certfile": args.ssl_certfile, "ssl_keyfile": args.ssl_keyfile}
    if args.workers > 1:
        uvicorn.run("interscity.services.api_gateway:create_app", factory=True, host="0.0.0.0", port=args.port, workers=args.workers, log_level="warning", **ssl_kwargs)
    else:
        adaptors = [u.strip() for u in args.adaptor_backends.split(",") if u.strip()]
        collectors = [u.strip() for u in args.collector_backends.split(",") if u.strip()]
        uvicorn.run(create_app(adaptor_urls=adaptors, collector_urls=collectors), host="0.0.0.0", port=args.port, log_level="warning", **ssl_kwargs)
