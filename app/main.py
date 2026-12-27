import asyncio
import logging
import os
from contextlib import asynccontextmanager

from fastapi import FastAPI, Header
from fastapi.middleware.cors import CORSMiddleware

from . import auth, config, db, dispatch, errors, evals, orders, payments, riders, support, tracking

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logging.getLogger("httpx").setLevel(logging.WARNING)


_ready = False


async def _startup() -> None:
    global _ready
    if _ready:
        return
    await db.ensure()
    await auth.seed_admin()
    _ready = True


@asynccontextmanager
async def lifespan(_: FastAPI):
    tasks = []
    if not config.SERVERLESS:
        await _startup()
        await tracking.hub.ensure()
    if config.RUN_WORKER:
        tasks += [asyncio.create_task(dispatch.worker()), asyncio.create_task(dispatch.sweeper())]
    yield
    for t in tasks:
        t.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    await db.close()


app = FastAPI(title="Tomato Live", version="1.0.0", lifespan=lifespan,
              description="Order dispatch and live tracking backend")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])
errors.install(app)


@app.middleware("http")
async def lazy_startup(request, call_next):
    if not _ready:
        try:
            await _startup()
        except Exception:
            logging.getLogger("tomato").exception("startup failed")
            from fastapi.responses import JSONResponse
            return JSONResponse({"error": {"code": "UNAVAILABLE", "message": "Backing services unavailable",
                                           "details": None}}, status_code=503)
    return await call_next(request)
for module in (auth, orders, riders, tracking, payments, support):
    app.include_router(module.router)
if config.EVAL_ENABLED:
    app.include_router(evals.router)


@app.get("/health", tags=["ops"])
async def health():
    await db.pool.fetchval("SELECT 1")
    await db.r.ping()
    return {"ok": True}


@app.api_route("/api/internal/tick", methods=["GET", "POST"], tags=["ops"], include_in_schema=False)
async def tick(authorization: str | None = Header(None)):
    """Cron backstop for serverless: expire offers, re-queue, dispatch."""
    secret = os.getenv("CRON_SECRET")
    if secret and authorization != f"Bearer {secret}":
        raise errors.ApiError(401, "UNAUTHORIZED", "Bad cron secret")
    return await dispatch.tick()
