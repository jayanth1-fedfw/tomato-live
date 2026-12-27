import secrets
from pathlib import Path

import asyncpg
import redis.asyncio as redis

from . import config

pool: asyncpg.Pool
r: redis.Redis


def new_id(prefix: str) -> str:
    return f"{prefix}_{secrets.token_hex(8)}"


_lock = None


async def ensure() -> None:
    """Connect on first use (serverless cold start). Safe to call on every request."""
    global _lock
    if "pool" in globals():
        return
    import asyncio
    _lock = _lock or asyncio.Lock()
    async with _lock:
        if "pool" not in globals():
            await connect()


async def connect() -> None:
    global pool, r
    pool = await asyncpg.create_pool(config.DATABASE_URL, min_size=1, max_size=config.DB_POOL)
    r = redis.from_url(config.REDIS_URL, decode_responses=True)
    schema = (Path(__file__).parent / "schema.sql").read_text()
    async with pool.acquire() as c, c.transaction():
        await c.execute("SELECT pg_advisory_xact_lock(727274)")  # safe with several instances
        await c.execute(schema)


async def close() -> None:
    if "pool" not in globals():
        return
    await pool.close()
    await r.aclose()
