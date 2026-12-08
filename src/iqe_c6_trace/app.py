import logging
from contextlib import asynccontextmanager
from pathlib import Path

import asyncpg
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, RedirectResponse
from starlette.staticfiles import StaticFiles

from .api.content import router as content_router
from .api.otlp import router as otlp_router
from .api.query import router as query_router
from .config import Settings, get_settings
from .ingest.amqp import BusConsumer

log = logging.getLogger(__name__)


async def migrate(pool: asyncpg.Pool) -> None:
    migration_dir = Path(__file__).parent / "migrations"
    async with pool.acquire() as connection:
        for migration in sorted(migration_dir.glob("*.sql")):
            await connection.execute(migration.read_text())


def create_app(settings: Settings | None = None) -> FastAPI:
    configured = settings or get_settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        if not configured.token_set and not configured.allow_insecure:
            raise RuntimeError(
                "Set C6_API_TOKENS or explicitly enable C6_ALLOW_INSECURE for local use"
            )
        pool = await asyncpg.create_pool(configured.database_url, min_size=1, max_size=10)
        await migrate(pool)
        consumer = BusConsumer(configured, pool)
        app.state.settings = configured
        app.state.pool = pool
        app.state.consumer = consumer
        await consumer.start()
        try:
            yield
        finally:
            await consumer.stop()
            await pool.close()

    app = FastAPI(title="C6 Trace API", version="0.1.0", lifespan=lifespan)
    app.state.settings = configured
    app.include_router(otlp_router)
    app.include_router(content_router)
    app.include_router(query_router)

    web_dir = Path(__file__).parent / "web"
    if web_dir.is_dir():
        app.mount("/ui", StaticFiles(directory=web_dir, html=True), name="ui")

    @app.get("/", include_in_schema=False)
    async def web_home() -> RedirectResponse:
        return RedirectResponse("/ui/")

    @app.get("/healthz", include_in_schema=False)
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/readyz", include_in_schema=False)
    async def readiness(request: Request) -> JSONResponse:
        pool = getattr(request.app.state, "pool", None)
        if pool is None:
            return JSONResponse({"status": "not_ready"}, status_code=503)
        try:
            await pool.fetchval("SELECT 1")
        except Exception:
            log.exception("C6 readiness database check failed")
            return JSONResponse({"status": "not_ready"}, status_code=503)
        return JSONResponse({"status": "ready"})

    return app


app = create_app()
