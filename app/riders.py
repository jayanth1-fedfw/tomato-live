"""Rider location ingestion and offers."""
import time

from fastapi import APIRouter, Depends
from pydantic import AliasChoices, BaseModel, Field

from . import config, db, dispatch, tracking
from .auth import Actor, require
from .errors import ApiError

router = APIRouter(prefix="/api/riders", tags=["riders"])


class Ping(BaseModel):
    lat: float = Field(ge=-85, le=85)
    lng: float = Field(ge=-180, le=180, validation_alias=AliasChoices("lng", "lon"))


def _self_only(rider_id: str, actor: Actor) -> None:
    if actor.role != "admin" and actor.id != rider_id:
        raise ApiError(403, "FORBIDDEN", "You can only act as yourself")


@router.post("/{rider_id}/location")
async def location(rider_id: str, body: Ping, actor: Actor = Depends(require("rider"))):
    """Hot path: Redis only, no Postgres."""
    _self_only(rider_id, actor)
    pipe = db.r.pipeline()
    pipe.geoadd("riders:geo", (body.lng, body.lat, rider_id))
    pipe.zadd("riders:seen", {rider_id: time.time()})
    await pipe.execute()
    await tracking.publish_location(rider_id, body.lat, body.lng)
    return {"ok": True}


@router.get("/{rider_id}/offers")
async def offers(rider_id: str, actor: Actor = Depends(require("rider"))):
    _self_only(rider_id, actor)
    if config.SERVERLESS:
        await dispatch.tick()  # expire stale offers and re-offer, since no worker runs
    rows = await db.pool.fetch(
        "SELECT id,order_id,expires_at FROM offers WHERE rider_id=$1 AND status='PENDING' "
        "AND expires_at > clock_timestamp() ORDER BY created_at", rider_id)
    return {"offers": [{"offer_id": x["id"], "order_id": x["order_id"],
                        "expires_at": x["expires_at"].isoformat()} for x in rows]}


@router.post("/{rider_id}/offers/{offer_id}/accept")
async def accept(rider_id: str, offer_id: str, actor: Actor = Depends(require("rider"))):
    _self_only(rider_id, actor)
    order_id = await db.pool.fetchval("SELECT order_id FROM offers WHERE id=$1 AND rider_id=$2",
                                      offer_id, rider_id)
    if not order_id:
        raise ApiError(404, "OFFER_NOT_FOUND", "Offer not found")

    async with db.pool.acquire() as c, c.transaction():
        o = await c.fetchrow("SELECT * FROM orders WHERE id=$1 FOR UPDATE", order_id)
        won = await c.fetchval(
            "UPDATE offers SET status='ACCEPTED' WHERE id=$1 AND status='PENDING' "
            "AND expires_at > clock_timestamp() RETURNING id", offer_id)
        if not won:
            status = await c.fetchval("SELECT status FROM offers WHERE id=$1", offer_id)
            if status in ("ACCEPTED", "COMPLETED"):  # a retried accept is not an error
                return {"offer_id": offer_id, "order_id": order_id, "status": "ACCEPTED"}
            if status == "CANCELLED":
                raise ApiError(409, "OFFER_CANCELLED", "The order was cancelled")
            raise ApiError(409, "OFFER_EXPIRED", "Offer expired and moved to another rider")
        o = await c.fetchrow(
            "UPDATE orders SET rider_id=$2, updated_at=clock_timestamp() "
            "WHERE id=$1 AND rider_id IS NULL AND status='READY' RETURNING *", order_id, rider_id)
        if not o:  # raising rolls the offer update back
            raise ApiError(409, "OFFER_NOT_AVAILABLE", "Order is no longer available")
        await c.execute("INSERT INTO order_events(order_id,event,actor) VALUES($1,'ASSIGNED',$2)",
                        order_id, rider_id)

    await tracking.publish_order(o, "assigned")
    return {"offer_id": offer_id, "order_id": order_id, "status": "ACCEPTED"}
