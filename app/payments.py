"""Signed webhook from the mock payment provider."""
import hashlib
import hmac
import json
import time
from decimal import Decimal, InvalidOperation

from fastapi import APIRouter, Header, Request

from . import config, db, tracking
from .errors import ApiError

router = APIRouter(prefix="/api/payments", tags=["payments"])


def sign(raw: bytes, timestamp: int, secret: str) -> str:
    mac = hmac.new(secret.encode(), f"{timestamp}.".encode() + raw, hashlib.sha256)
    return f"t={timestamp},v1={mac.hexdigest()}"


def verify(raw: bytes, header: str | None) -> None:
    try:
        parts = dict(p.strip().split("=", 1) for p in (header or "").split(","))
        timestamp, given = int(parts["t"]), parts["v1"]
    except (ValueError, KeyError):
        raise ApiError(401, "INVALID_SIGNATURE", "Missing or malformed X-Signature")
    expected = sign(raw, timestamp, config.WEBHOOK_SECRET).split("v1=")[1]
    if not hmac.compare_digest(expected.encode(), given.encode()):
        raise ApiError(401, "INVALID_SIGNATURE", "Signature does not match")
    if abs(time.time() - timestamp) > config.WEBHOOK_TOLERANCE_S:
        raise ApiError(401, "STALE_SIGNATURE", "Timestamp outside the allowed window")


@router.post("/webhook")
async def webhook(request: Request, x_signature: str | None = Header(None)):
    raw = await request.body()
    verify(raw, x_signature)  # verify the exact bytes before parsing them
    try:
        event = json.loads(raw)
        event_id, event_type = str(event["id"]), str(event["type"])
        if event_type != "payment.succeeded":
            return {"status": "ignored"}
        order_id = str(event["data"]["order_id"])
        amount = Decimal(str(event["data"]["amount"]))
    except (ValueError, KeyError, TypeError, InvalidOperation):
        raise ApiError(400, "VALIDATION_ERROR", "Malformed event")

    # One transaction: if anything fails, the event id is not recorded and can be retried.
    async with db.pool.acquire() as c, c.transaction():
        first_time = await c.fetchval(
            "INSERT INTO webhook_events(id,order_id) VALUES($1,$2) ON CONFLICT DO NOTHING RETURNING id",
            event_id, order_id)
        if not first_time:
            raise ApiError(409, "DUPLICATE_EVENT", "Event already processed")
        o = await c.fetchrow("SELECT * FROM orders WHERE id=$1 FOR UPDATE", order_id)
        if not o:
            raise ApiError(404, "ORDER_NOT_FOUND", "Order not found")
        if amount != o["total"]:
            raise ApiError(400, "AMOUNT_MISMATCH", "Amount does not match the order total")
        changed = o["payment_status"] == "PENDING"
        if changed:
            paid = "REFUND_DUE" if o["status"] == "CANCELLED" else "PAID"
            o = await c.fetchrow(
                "UPDATE orders SET payment_status=$2, updated_at=clock_timestamp() WHERE id=$1 RETURNING *",
                order_id, paid)
            await c.execute("INSERT INTO order_events(order_id,event,actor) VALUES($1,$2,'payment-provider')",
                            order_id, paid)
    if changed:
        await tracking.publish_order(o, "payment")
    return {"status": "processed"}
