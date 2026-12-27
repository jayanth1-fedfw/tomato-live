"""Order API and state machine."""
import hashlib
import json
from decimal import Decimal

from fastapi import APIRouter, Depends, Header, Response
from pydantic import AliasChoices, BaseModel, Field
from typing import Literal

from . import config, db, dispatch, tracking
from .auth import Actor, require
from .errors import ApiError
from .ratelimit import limit

router = APIRouter(prefix="/api/orders", tags=["orders"])

# (from, to) -> roles that may do it. Anything not listed is illegal.
TRANSITIONS = {
    ("PLACED", "ACCEPTED"): {"restaurant", "admin"},
    ("ACCEPTED", "READY"): {"restaurant", "admin"},
    ("READY", "PICKED_UP"): {"rider", "admin"},
    ("PICKED_UP", "DELIVERED"): {"rider", "admin"},
    ("PLACED", "CANCELLED"): {"customer", "restaurant", "admin"},
    ("ACCEPTED", "CANCELLED"): {"restaurant", "admin"},
    ("READY", "CANCELLED"): {"admin"},
}


class Point(BaseModel):
    lat: float = Field(ge=-85, le=85)
    lng: float = Field(ge=-180, le=180)


class Item(BaseModel):
    name: str = Field("item", max_length=120)
    qty: int = Field(1, ge=1, le=100, validation_alias=AliasChoices("qty", "quantity"))
    price: Decimal = Field(Decimal("100"), gt=0, le=100000)  # no menu service: default price


class NewOrder(BaseModel):
    restaurant_id: str = Field(validation_alias=AliasChoices("restaurant_id", "restaurantId"))
    items: list[Item] = Field(default_factory=lambda: [Item()], min_length=1, max_length=50)
    total: Decimal | None = Field(None, gt=0, le=1_000_000)
    dropoff: Point | None = Field(None, validation_alias=AliasChoices("dropoff", "delivery_location"))


class StatusChange(BaseModel):
    status: Literal["ACCEPTED", "READY", "PICKED_UP", "DELIVERED", "CANCELLED"]


def _number(d: Decimal):
    return int(d) if d == d.to_integral_value() else float(d)


async def order_view(o) -> dict:
    loc = await tracking.rider_location(o["rider_id"]) if o["status"] not in tracking.TERMINAL else None
    pickup, drop = (o["pickup_lat"], o["pickup_lng"]), (o["drop_lat"], o["drop_lng"])
    return {
        "id": o["id"], "status": o["status"], "total": _number(o["total"]),
        "payment_status": o["payment_status"], "customer_id": o["customer_id"],
        "restaurant_id": o["restaurant_id"], "rider_id": o["rider_id"],
        "items": json.loads(o["items"]),
        "pickup": {"lat": pickup[0], "lng": pickup[1]},
        "dropoff": {"lat": drop[0], "lng": drop[1]},
        "rider_location": {"lat": loc[0], "lng": loc[1]} if loc else None,
        "eta_seconds": tracking.eta_seconds(o["status"], loc, pickup, drop),
        "created_at": o["created_at"].isoformat(),
    }


def can_see(o, actor: Actor) -> bool:
    return actor.role == "admin" or actor.id == {
        "customer": o["customer_id"], "restaurant": o["restaurant_id"], "rider": o["rider_id"],
    }.get(actor.role)


async def load_visible_order(order_id: str, actor: Actor):
    o = await db.pool.fetchrow("SELECT * FROM orders WHERE id=$1", order_id)
    if not o or not can_see(o, actor):  # 404 for both, so order ids cannot be probed
        raise ApiError(404, "ORDER_NOT_FOUND", "Order not found")
    return o


@router.post("", status_code=201)
async def create_order(body: NewOrder, response: Response,
                       idempotency_key: str = Header(min_length=1, max_length=200),
                       actor: Actor = Depends(require("customer"))):
    if actor.role != "customer":
        raise ApiError(403, "FORBIDDEN", "Only customers can place orders")
    await limit(f"orders:{actor.id}", 120, 10)
    request_hash = hashlib.sha256(body.model_dump_json().encode()).hexdigest()

    restaurant = await db.pool.fetchrow(
        "SELECT lat,lng FROM users WHERE id=$1 AND role='restaurant'", body.restaurant_id)
    if not restaurant:
        raise ApiError(404, "RESTAURANT_NOT_FOUND", "Restaurant not found")
    customer = await db.pool.fetchrow("SELECT lat,lng FROM users WHERE id=$1", actor.id)
    if not customer:
        raise ApiError(401, "UNAUTHORIZED", "Account no longer exists")
    if body.dropoff:
        drop = (body.dropoff.lat, body.dropoff.lng)
    elif customer["lat"] is not None:
        drop = (customer["lat"], customer["lng"])
    else:
        drop = (restaurant["lat"] + 0.01, restaurant["lng"] + 0.01)

    total = body.total or sum(i.price * i.qty for i in body.items)
    items = json.dumps([{"name": i.name, "qty": i.qty, "price": _number(i.price)} for i in body.items])

    async with db.pool.acquire() as c, c.transaction():
        o = await c.fetchrow(
            "INSERT INTO orders(id,customer_id,restaurant_id,total,items,pickup_lat,pickup_lng,"
            "drop_lat,drop_lng,idempotency_key,request_hash) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11) "
            "ON CONFLICT (customer_id, idempotency_key) DO NOTHING RETURNING *",
            db.new_id("ord"), actor.id, body.restaurant_id, total, items,
            restaurant["lat"], restaurant["lng"], drop[0], drop[1], idempotency_key, request_hash)
        if o:
            await c.execute("INSERT INTO order_events(order_id,event,actor) VALUES($1,'PLACED',$2)",
                            o["id"], actor.id)

    if o:
        await tracking.cache_route(o)
    else:  # same key again: return the original order, never a second one
        o = await db.pool.fetchrow("SELECT * FROM orders WHERE customer_id=$1 AND idempotency_key=$2",
                                   actor.id, idempotency_key)
        if o["request_hash"] != request_hash:
            raise ApiError(409, "IDEMPOTENCY_KEY_REUSED", "This key was used with a different request body")
        response.headers["Idempotent-Replayed"] = "true"
    return await order_view(o)


@router.get("/{order_id}")
async def get_order(order_id: str, actor: Actor = Depends(require("customer", "restaurant", "rider"))):
    o = await load_visible_order(order_id, actor)
    events = await db.pool.fetch("SELECT event,at FROM order_events WHERE order_id=$1 ORDER BY id", order_id)
    return {**await order_view(o), "timeline": [{"event": e["event"], "at": e["at"].isoformat()} for e in events]}


@router.post("/{order_id}/status")
async def change_status(order_id: str, body: StatusChange,
                        actor: Actor = Depends(require("customer", "restaurant", "rider"))):
    new = body.status
    async with db.pool.acquire() as c, c.transaction():
        o = await c.fetchrow("SELECT * FROM orders WHERE id=$1 FOR UPDATE", order_id)
        if not o or not can_see(o, actor):
            raise ApiError(404, "ORDER_NOT_FOUND", "Order not found")
        allowed = TRANSITIONS.get((o["status"], new))
        if allowed is None:
            raise ApiError(409, "ILLEGAL_TRANSITION", f"Cannot go from {o['status']} to {new}")
        if actor.role not in allowed:
            raise ApiError(403, "FORBIDDEN", f"A {actor.role} cannot set {new} from {o['status']}")
        if new == "ACCEPTED" and o["payment_status"] != "PAID":
            raise ApiError(409, "PAYMENT_REQUIRED", "Order cannot be accepted before payment succeeds")
        if new == "PICKED_UP" and not o["rider_id"]:
            raise ApiError(409, "NO_RIDER", "No rider has accepted this order yet")

        o = await c.fetchrow(
            "UPDATE orders SET status=$2::text, updated_at=clock_timestamp(), payment_status = "
            "CASE WHEN $2::text='CANCELLED' AND payment_status='PAID' THEN 'REFUND_DUE' ELSE payment_status END "
            "WHERE id=$1 RETURNING *", order_id, new)
        if new in ("DELIVERED", "CANCELLED"):
            # free the rider's slot: exactly one slot per live offer row
            closed = "COMPLETED" if new == "DELIVERED" else "CANCELLED"
            rider = await c.fetchval(
                "UPDATE offers SET status=$2 WHERE order_id=$1 AND status IN ('PENDING','ACCEPTED') "
                "RETURNING rider_id", order_id, closed)
            if rider:
                await c.execute("UPDATE riders SET load = load - 1 WHERE id=$1", rider)
        await c.execute("INSERT INTO order_events(order_id,event,actor) VALUES($1,$2,$3)",
                        order_id, new, actor.id)

    await tracking.publish_order(o)
    if new == "READY":
        await dispatch.enqueue(order_id)  # the worker dispatches; never inside this request
        if config.SERVERLESS:
            await dispatch.tick()  # no worker process on serverless: drain the queue now
    return await order_view(o)
