"""Async dispatch worker.

Queue: Redis sorted set (score = time the job is due).
Truth: Postgres. Three independent guards against bad assignments:
  1. the order row is locked while it is being offered or accepted,
  2. unique index: one live offer per order,
  3. rider row is locked + CHECK(load <= capacity).
"""
import asyncio
import logging
import time

from . import config, db, tracking

log = logging.getLogger("tomato")
QUEUE = "dispatch:queue"

POP_DUE = """
local ids = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, ARGV[2])
if #ids > 0 then redis.call('ZREM', KEYS[1], unpack(ids)) end
return ids
"""

DROP_OFFLINE = """
local ids = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', '(' .. ARGV[1], 'LIMIT', 0, 1000)
if #ids > 0 then
  redis.call('ZREM', KEYS[1], unpack(ids))
  redis.call('ZREM', KEYS[2], unpack(ids))
end
return #ids
"""


async def enqueue(order_id: str, delay_s: float = 0) -> None:
    await db.r.zadd(QUEUE, {order_id: time.time() + delay_s})


async def nearby_riders(lat: float, lng: float, radius_km: float) -> list[str]:
    """Online riders within the radius, nearest first."""
    ids = await db.r.geosearch("riders:geo", longitude=lng, latitude=lat, radius=radius_km,
                               unit="km", sort="ASC", count=200)
    if not ids:
        return []
    seen = await db.r.zmscore("riders:seen", ids)
    cutoff = time.time() - config.OFFLINE_AFTER_S
    return [i for i, at in zip(ids, seen) if at and at >= cutoff]


async def dispatch_order(order_id: str) -> str | None:
    """Offer one READY order to one rider. Safe to call any number of times, in parallel."""
    o = await db.pool.fetchrow("SELECT status,rider_id,pickup_lat,pickup_lng FROM orders WHERE id=$1", order_id)
    if not o or o["status"] != "READY" or o["rider_id"]:
        return None

    # surge: the longer the backlog, the wider we search (up to 2x)
    radius = config.RADIUS_KM * (1 + min(await db.r.zcard(QUEUE) / 50, 1))
    candidates = await nearby_riders(o["pickup_lat"], o["pickup_lng"], radius)

    async with db.pool.acquire() as c, c.transaction():
        o = await c.fetchrow("SELECT * FROM orders WHERE id=$1 FOR UPDATE", order_id)
        if o["status"] != "READY" or o["rider_id"]:
            return None
        if await c.fetchval("SELECT 1 FROM offers WHERE order_id=$1 AND status='PENDING'", order_id):
            return None

        rider_id = None
        if candidates:
            # Batching first (a rider already collecting from this restaurant for a nearby drop),
            # then distance. SKIP LOCKED: never wait on a rider another dispatcher is using.
            rider_id = await c.fetchval(
                """
                SELECT r.id FROM riders r
                WHERE r.id = ANY($1::text[]) AND r.load < r.capacity
                  AND NOT EXISTS (SELECT 1 FROM offers x WHERE x.order_id=$2 AND x.rider_id=r.id
                                  AND x.status='EXPIRED'
                                  AND x.expires_at > clock_timestamp() - make_interval(secs => $3))
                ORDER BY ($4::boolean AND EXISTS (
                            SELECT 1 FROM orders b WHERE b.rider_id=r.id AND b.status='READY'
                              AND b.restaurant_id=$5
                              AND abs(b.drop_lat - $6) < 0.015 AND abs(b.drop_lng - $7) < 0.015)) DESC,
                         array_position($1::text[], r.id)
                LIMIT 1
                FOR NO KEY UPDATE OF r SKIP LOCKED
                """,
                candidates, order_id, float(config.RETRY_COOLDOWN_S), config.BATCHING,
                o["restaurant_id"], o["drop_lat"], o["drop_lng"])

        if rider_id:
            await c.execute("UPDATE riders SET load = load + 1 WHERE id=$1", rider_id)
            offer_id = db.new_id("off")
            await c.execute(
                "INSERT INTO offers(id,order_id,rider_id,expires_at) "
                "VALUES($1,$2,$3, clock_timestamp() + make_interval(secs => $4))",
                offer_id, order_id, rider_id, float(config.OFFER_TTL_S))
            await c.execute("INSERT INTO order_events(order_id,event,actor) VALUES($1,'OFFERED',$2)",
                            order_id, rider_id)
            return offer_id

    await enqueue(order_id, delay_s=2)  # nobody free right now, try again shortly
    return None


async def expire_offers() -> int:
    due = await db.pool.fetch(
        "SELECT id,order_id FROM offers WHERE status='PENDING' AND expires_at <= clock_timestamp() LIMIT 200")
    expired = 0
    for offer in due:
        async with db.pool.acquire() as c, c.transaction():
            # same lock order as accept (order first), so exactly one of the two wins
            await c.execute("SELECT 1 FROM orders WHERE id=$1 FOR UPDATE", offer["order_id"])
            rider = await c.fetchval(
                "UPDATE offers SET status='EXPIRED' WHERE id=$1 AND status='PENDING' "
                "AND expires_at <= clock_timestamp() RETURNING rider_id", offer["id"])
            if rider:
                await c.execute("UPDATE riders SET load = load - 1 WHERE id=$1", rider)
                await c.execute("INSERT INTO order_events(order_id,event,actor) VALUES($1,'OFFER_EXPIRED',$2)",
                                offer["order_id"], rider)
        if rider:
            expired += 1
            await enqueue(offer["order_id"])
    return expired


async def reconcile() -> None:
    """If a worker died mid-job or Redis was wiped, put stranded READY orders back."""
    rows = await db.pool.fetch(
        "SELECT id FROM orders o WHERE status='READY' AND rider_id IS NULL AND NOT EXISTS "
        "(SELECT 1 FROM offers f WHERE f.order_id=o.id AND f.status='PENDING') ORDER BY created_at LIMIT 500")
    if rows:
        now = time.time()
        await db.r.zadd(QUEUE, {row["id"]: now for row in rows}, nx=True)


async def drop_offline_riders() -> int:
    return await db.r.eval(DROP_OFFLINE, 2, "riders:seen", "riders:geo", time.time() - config.OFFLINE_AFTER_S)


async def _safe_dispatch(order_id: str, gate: asyncio.Semaphore) -> None:
    async with gate:
        try:
            offer_id = await dispatch_order(order_id)
            if offer_id:
                o = await db.pool.fetchrow("SELECT * FROM orders WHERE id=$1", order_id)
                await tracking.publish_order(o, "offered")
        except Exception:
            log.exception("dispatch failed for %s", order_id)
            await enqueue(order_id, delay_s=1)


async def tick() -> dict:
    """One pass of everything the background worker and sweeper do. Used where no process stays alive."""
    expired = await expire_offers()
    await reconcile()
    await drop_offline_riders()
    gate = asyncio.Semaphore(max(1, config.DB_POOL // 2))
    handled = 0
    for _ in range(5):
        ids = await db.r.eval(POP_DUE, 1, QUEUE, time.time(), 50)
        if not ids:
            break
        handled += len(ids)
        await asyncio.gather(*(_safe_dispatch(i, gate) for i in ids))
    return {"expired": expired, "dispatched": handled}


async def worker() -> None:
    gate = asyncio.Semaphore(max(1, config.DB_POOL // 2))
    while True:
        try:
            ids = await db.r.eval(POP_DUE, 1, QUEUE, time.time(), 50)
            await asyncio.gather(*(_safe_dispatch(i, gate) for i in ids))
            if not ids:
                await asyncio.sleep(0.2)
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("worker loop failed")
            await asyncio.sleep(1)


async def sweeper() -> None:
    tick = 0
    while True:
        try:
            await expire_offers()
            if tick % 5 == 0:
                await reconcile()
                await drop_offline_riders()
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("sweeper failed")
        tick += 1
        await asyncio.sleep(1)
