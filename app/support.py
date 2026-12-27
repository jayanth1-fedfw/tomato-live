"""AI support. The model may only learn about orders through tools backed by the database,
and its wording is checked against the real status before it is returned."""
import json
import logging
import re
from datetime import datetime, timezone

import httpx
from fastapi import APIRouter, Depends
from pydantic import AliasChoices, BaseModel, Field

from . import config, db, tracking
from .auth import Actor, require
from .errors import ApiError
from .ratelimit import limit

router = APIRouter(tags=["support"])
log = logging.getLogger("tomato")

# how long each stage may take (seconds) before we call it a delay
STAGE_LIMIT = {"PAYMENT": 120, "PLACED": 180, "ACCEPTED": 1200, "READY_UNASSIGNED": 90,
               "READY_ASSIGNED": 600, "PICKED_UP": 1800}
EXPLAIN = {
    "ON_TIME": "Everything is moving at the normal pace.",
    "PAYMENT_PENDING": "We have not received your payment confirmation yet.",
    "RESTAURANT_NOT_ACCEPTING": "The restaurant has not accepted the order yet.",
    "KITCHEN_DELAY": "The kitchen is taking longer than usual to prepare the food.",
    "NO_RIDER_AVAILABLE": "No rider is free near the restaurant right now.",
    "RIDERS_NOT_ACCEPTING": "Riders we offered the order to did not accept in time.",
    "RIDER_SLOW_PICKUP": "The rider is taking longer than usual to collect the food.",
    "SLOW_DELIVERY": "The trip to you is taking longer than usual.",
    "CANCELLED": "The order was cancelled.",
}
STATUS_TEXT = {
    "PLACED": "placed and waiting for the restaurant",
    "ACCEPTED": "accepted and being prepared",
    "READY": "ready at the restaurant and not yet picked up",
    "PICKED_UP": "picked up and on its way",
    "DELIVERED": "delivered",
    "CANCELLED": "cancelled",
}


def classify(o, events, now: datetime) -> str:
    if o["status"] == "CANCELLED":
        return "CANCELLED"
    if o["status"] == "DELIVERED":
        return "ON_TIME"

    def since(*names) -> float:
        at = [e["at"] for e in events if e["event"] in names]
        return (now - at[-1]).total_seconds() if at else 0

    status = o["status"]
    if o["payment_status"] == "PENDING":
        return "PAYMENT_PENDING" if since("PLACED") > STAGE_LIMIT["PAYMENT"] else "ON_TIME"
    if status == "PLACED":
        return "RESTAURANT_NOT_ACCEPTING" if since("PAID") > STAGE_LIMIT["PLACED"] else "ON_TIME"
    if status == "ACCEPTED":
        return "KITCHEN_DELAY" if since("ACCEPTED") > STAGE_LIMIT["ACCEPTED"] else "ON_TIME"
    if status == "READY" and not o["rider_id"]:
        if sum(e["event"] == "OFFER_EXPIRED" for e in events) >= 2:
            return "RIDERS_NOT_ACCEPTING"
        return "NO_RIDER_AVAILABLE" if since("READY") > STAGE_LIMIT["READY_UNASSIGNED"] else "ON_TIME"
    if status == "READY":
        return "RIDER_SLOW_PICKUP" if since("ASSIGNED") > STAGE_LIMIT["READY_ASSIGNED"] else "ON_TIME"
    return "SLOW_DELIVERY" if since("PICKED_UP") > STAGE_LIMIT["PICKED_UP"] else "ON_TIME"


async def facts(order_id: str, actor: Actor) -> dict:
    """Ownership is enforced here, never by the model."""
    o = await db.pool.fetchrow("SELECT * FROM orders WHERE id=$1", order_id)
    if not o or (actor.role != "admin" and o["customer_id"] != actor.id):
        return {"error": "order not found"}
    events = await db.pool.fetch("SELECT event,at FROM order_events WHERE order_id=$1 ORDER BY id", order_id)
    now = datetime.now(timezone.utc)
    loc = await tracking.rider_location(o["rider_id"])
    eta = tracking.eta_seconds(o["status"], loc, (o["pickup_lat"], o["pickup_lng"]),
                               (o["drop_lat"], o["drop_lng"]))
    reason = classify(o, events, now)
    return {
        "order_id": o["id"], "status": o["status"], "status_meaning": STATUS_TEXT[o["status"]],
        "payment_status": o["payment_status"], "rider_assigned": bool(o["rider_id"]),
        "minutes_since_placed": int((now - o["created_at"]).total_seconds() // 60),
        "eta_minutes": None if eta is None or o["status"] in tracking.TERMINAL else max(1, round(eta / 60)),
        "delay_reason": reason, "delay_explanation": EXPLAIN[reason],
        "timeline": [f"{e['event']} at {e['at']:%H:%M} UTC" for e in events],
    }


def template_answer(f: dict) -> str:
    text = f"Your order {f['order_id']} is {f['status_meaning']}. {f['delay_explanation']}"
    if f["eta_minutes"]:
        text += f" Estimated arrival in about {f['eta_minutes']} minutes."
    return text


def contradicts(answer: str, status: str) -> bool:
    """True if the text claims a stage the order has not reached."""
    text = re.sub(r"(\bnot\b|n['’]t\b|\byet to\b|\bwaiting\b|\bonce\b|\bafter\b|\bwhen\b)[^.,;!?]*",
                  "", answer.lower())
    if re.search(r"\bcancell?ed\b", text) and status != "CANCELLED":
        return True
    reached = {"PLACED": 0, "ACCEPTED": 1, "READY": 2, "PICKED_UP": 3, "DELIVERED": 4}.get(status, -1)
    claims = [(r"delivered", 4), (r"picked up|on (its|the) way|out for delivery", 3),
              (r"ready", 2), (r"accepted", 1)]
    return any(reached < stage and re.search(rf"\b({words})\b", text) for words, stage in claims)


TOOLS = [
    {"type": "function", "function": {
        "name": "list_my_orders", "description": "Recent orders of the signed-in customer, newest first",
        "parameters": {"type": "object", "properties": {}}}},
    {"type": "function", "function": {
        "name": "get_order", "description": "Live status, ETA, timeline and delay reason of one order",
        "parameters": {"type": "object", "properties": {"order_id": {"type": "string"}},
                       "required": ["order_id"]}}},
]
SYSTEM = ("You are Tomato's order support agent. Use the tools before saying anything about an order. "
          "State only what the tool results say; never guess a status, time or reason. "
          "Answer in at most three short sentences.")


async def run_tool(name: str, args: dict, actor: Actor) -> dict:
    if name == "list_my_orders":
        rows = await db.pool.fetch(
            "SELECT id,status,created_at FROM orders WHERE customer_id=$1 ORDER BY created_at DESC LIMIT 5",
            actor.id)
        return {"orders": [{"order_id": x["id"], "status": x["status"],
                            "placed_at": x["created_at"].isoformat()} for x in rows]}
    if name == "get_order":
        return await facts(str(args.get("order_id", "")), actor)
    return {"error": "unknown tool"}


async def ask_model(question: str, order_id: str | None, actor: Actor) -> tuple[str, list[dict]]:
    hint = f"\n(The customer is asking about order {order_id}.)" if order_id else ""
    messages = [{"role": "system", "content": SYSTEM}, {"role": "user", "content": question + hint}]
    looked_up: list[dict] = []
    async with httpx.AsyncClient(timeout=15) as http:
        for _ in range(4):
            res = await http.post(f"{config.LLM_BASE_URL}/chat/completions",
                                  headers={"Authorization": f"Bearer {config.LLM_API_KEY}"},
                                  json={"model": config.LLM_MODEL, "messages": messages,
                                        "tools": TOOLS, "temperature": 0})
            res.raise_for_status()
            msg = res.json()["choices"][0]["message"]
            calls = msg.get("tool_calls")
            if not calls:
                return (msg.get("content") or "").strip(), looked_up
            messages.append({"role": "assistant", "content": msg.get("content") or "", "tool_calls": calls})
            for call in calls:
                args = json.loads(call["function"].get("arguments") or "{}")
                result = await run_tool(call["function"]["name"], args or {}, actor)
                if "status" in result:
                    looked_up.append(result)
                messages.append({"role": "tool", "tool_call_id": call["id"], "content": json.dumps(result)})
    return "", looked_up


class Question(BaseModel):
    question: str = Field(min_length=1, max_length=500, validation_alias=AliasChoices("question", "message"))
    order_id: str | None = Field(None, max_length=64)


@router.post("/api/support/ask")
async def ask(body: Question, actor: Actor = Depends(require("customer"))):
    await limit(f"support:{actor.id}", 20, 60)
    order_id = body.order_id or await db.pool.fetchval(
        "SELECT id FROM orders WHERE customer_id=$1 ORDER BY created_at DESC LIMIT 1", actor.id)
    if not order_id:
        return {"answer": "You have no orders yet.", "order_id": None, "status": None,
                "delay_reason": None, "source": "rules"}
    truth = await facts(order_id, actor)
    if "error" in truth:
        raise ApiError(404, "ORDER_NOT_FOUND", "Order not found")

    answer, source = template_answer(truth), "rules"
    if config.LLM_API_KEY:
        try:
            text, looked_up = await ask_model(body.question, order_id, actor)
            # accept only a grounded answer about this order that claims nothing untrue
            if (text and [f["order_id"] for f in looked_up] == [order_id]
                    and not contradicts(text, looked_up[0]["status"])):
                answer, source, truth = text, "llm", looked_up[0]
        except Exception as e:  # rate limit, timeout, bad model output
            log.warning("LLM unavailable, using rules: %s", e)
    return {"answer": answer, "order_id": order_id, "status": truth["status"],
            "delay_reason": truth["delay_reason"], "source": source}


@router.get("/api/admin/delays", tags=["ops"], summary="Delay reasons of all open orders (admin)")
async def delays(actor: Actor = Depends(require("admin"))):
    orders = await db.pool.fetch("SELECT * FROM orders WHERE status NOT IN ('DELIVERED','CANCELLED') "
                                 "ORDER BY created_at LIMIT 500")
    events = await db.pool.fetch("SELECT order_id,event,at FROM order_events WHERE order_id = ANY($1) ORDER BY id",
                                 [o["id"] for o in orders])
    by_order: dict[str, list] = {}
    for e in events:
        by_order.setdefault(e["order_id"], []).append(e)
    now, rows, summary = datetime.now(timezone.utc), [], {}
    for o in orders:
        reason = classify(o, by_order.get(o["id"], []), now)
        summary[reason] = summary.get(reason, 0) + 1
        if reason != "ON_TIME":
            rows.append({"order_id": o["id"], "status": o["status"], "reason": reason})
    return {"summary": summary, "delayed": rows}
