"""Realtime gateway: Redis pub/sub in, Server-Sent Events out, plus ETA."""
import asyncio
import json
import logging
import math
from collections import defaultdict

from fastapi import APIRouter, Depends, Query
from fastapi.responses import StreamingResponse
from fastapi.security import HTTPAuthorizationCredentials

from . import db
from .auth import Actor, bearer, decode_token
from .errors import ApiError

router = APIRouter(tags=["tracking"])
log = logging.getLogger("tomato")

SPEED_KMPH = 18.0   # city two-wheeler average
ROAD_FACTOR = 1.3   # roads are longer than a straight line
TERMINAL = ("DELIVERED", "CANCELLED")


def km(a: tuple[float, float], b: tuple[float, float]) -> float:
    lat1, lng1, lat2, lng2 = map(math.radians, (*a, *b))
    h = math.sin((lat2 - lat1) / 2) ** 2 + math.cos(lat1) * math.cos(lat2) * math.sin((lng2 - lng1) / 2) ** 2
    return 2 * 6371 * math.asin(math.sqrt(h))


def _travel_s(a, b) -> float:
    return km(a, b) * ROAD_FACTOR / SPEED_KMPH * 3600


def eta_seconds(status: str, rider, pickup, drop) -> int | None:
    if status == "CANCELLED":
        return None
    if status == "DELIVERED":
        return 0
    if status == "PICKED_UP":
        return int(_travel_s(rider or pickup, drop))
    if rider:  # assigned, going to the restaurant first
        return int(_travel_s(rider, pickup) + _travel_s(pickup, drop) + 60)
    prep = {"PLACED": 900, "ACCEPTED": 600, "READY": 0}[status]
    return int(prep + 300 + _travel_s(pickup, drop))  # 300s: finding a rider and reaching pickup


async def rider_location(rider_id: str | None):
    if not rider_id:
        return None
    pos = (await db.r.geopos("riders:geo", rider_id))[0]
    return (pos[1], pos[0]) if pos else None


# Route cache: lets a location ping compute ETAs without touching Postgres.
async def cache_route(o) -> None:
    key = f"route:{o['id']}"
    pipe = db.r.pipeline()
    pipe.hset(key, mapping={"status": o["status"], "plat": o["pickup_lat"], "plng": o["pickup_lng"],
                            "dlat": o["drop_lat"], "dlng": o["drop_lng"]})
    pipe.expire(key, 86400)
    if o["rider_id"]:
        rider_key = f"rider_orders:{o['rider_id']}"
        if o["status"] in TERMINAL:
            pipe.srem(rider_key, o["id"])
        else:
            pipe.sadd(rider_key, o["id"])
    await pipe.execute()


async def publish(order_id: str, event: dict) -> None:
    await db.r.publish(f"order:{order_id}", json.dumps({"order_id": order_id, **event}))


async def publish_order(o, event_type: str = "status") -> None:
    """Call after a committed change to an order row."""
    await cache_route(o)
    loc = await rider_location(o["rider_id"])
    await publish(o["id"], {
        "type": event_type, "status": o["status"], "payment_status": o["payment_status"],
        "rider_id": o["rider_id"],
        "rider_location": {"lat": loc[0], "lng": loc[1]} if loc else None,
        "eta_seconds": eta_seconds(o["status"], loc, (o["pickup_lat"], o["pickup_lng"]),
                                   (o["drop_lat"], o["drop_lng"])),
    })


async def publish_location(rider_id: str, lat: float, lng: float) -> None:
    order_ids = list(await db.r.smembers(f"rider_orders:{rider_id}"))
    if not order_ids:
        return
    pipe = db.r.pipeline()
    for order_id in order_ids:
        pipe.hgetall(f"route:{order_id}")
    for order_id, route in zip(order_ids, await pipe.execute()):
        if not route or route["status"] in TERMINAL:
            continue
        eta = eta_seconds(route["status"], (lat, lng),
                          (float(route["plat"]), float(route["plng"])),
                          (float(route["dlat"]), float(route["dlng"])))
        await publish(order_id, {"type": "location", "status": route["status"],
                                 "rider_location": {"lat": lat, "lng": lng}, "eta_seconds": eta})


class Hub:
    """One Redis subscription per process, fanned out to any number of SSE clients."""

    def __init__(self):
        self.clients: dict[str, set[asyncio.Queue]] = defaultdict(set)

    async def run(self, ready: asyncio.Event) -> None:
        while True:
            try:
                async with db.r.pubsub() as ps:
                    await ps.psubscribe("order:*")
                    ready.set()
                    async for msg in ps.listen():
                        if msg["type"] != "pmessage":
                            continue
                        order_id = msg["channel"].split(":", 1)[1]
                        for q in self.clients.get(order_id, ()):
                            if q.full():
                                q.get_nowait()  # slow client: drop the oldest event
                            q.put_nowait(json.loads(msg["data"]))
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("pubsub listener failed, reconnecting")
                await asyncio.sleep(1)

    async def ensure(self) -> None:
        """Start the Redis listener on first use (serverless has no startup hook we can rely on)."""
        if getattr(self, "task", None) and not self.task.done():
            await self.ready.wait()
            return
        self.ready = asyncio.Event()
        self.task = asyncio.create_task(self.run(self.ready))
        await asyncio.wait_for(self.ready.wait(), 10)

    def add(self, order_id: str) -> asyncio.Queue:
        q: asyncio.Queue = asyncio.Queue(maxsize=100)
        self.clients[order_id].add(q)
        return q

    def remove(self, order_id: str, q: asyncio.Queue) -> None:
        self.clients[order_id].discard(q)
        if not self.clients[order_id]:
            del self.clients[order_id]


hub = Hub()


def _sse(event: str, data: dict) -> str:
    return f"event: {event}\ndata: {json.dumps(data)}\n\n"


@router.get("/api/orders/{order_id}/track", summary="Live order tracking (Server-Sent Events)")
async def track(order_id: str,
                token: str | None = Query(None, description="JWT, for browser EventSource"),
                cred: HTTPAuthorizationCredentials | None = Depends(bearer)):
    raw = cred.credentials if cred else token
    if not raw:
        raise ApiError(401, "UNAUTHORIZED", "Missing bearer token")
    actor: Actor = decode_token(raw)
    from .orders import load_visible_order, order_view  # local import avoids a cycle
    await load_visible_order(order_id, actor)
    await hub.ensure()

    async def stream():
        q = hub.add(order_id)  # subscribe first, then snapshot, so nothing is missed
        try:
            snap = await order_view(await load_visible_order(order_id, actor))
            yield _sse("snapshot", snap)
            if snap["status"] in TERMINAL:
                return
            while True:
                try:
                    event = await asyncio.wait_for(q.get(), timeout=15)
                except TimeoutError:
                    yield ": keep-alive\n\n"
                    continue
                yield _sse(event["type"], event)
                if event["type"] == "status" and event["status"] in TERMINAL:
                    return
        finally:
            hub.remove(order_id, q)

    return StreamingResponse(stream(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})
