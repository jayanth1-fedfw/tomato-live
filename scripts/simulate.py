#!/usr/bin/env python3
"""Drives a running server: moving riders, paid orders, accepts, deliveries, live tracking.
Then checks that no order had two riders and no rider exceeded capacity.

  python scripts/simulate.py --base http://localhost:8000 --orders 200 --riders 100
The server needs EVAL_ENABLED=true and the same webhook secret.
"""
import argparse
import asyncio
import hashlib
import hmac
import json
import math
import random
import sys
import time
import uuid
from collections import Counter, defaultdict

import httpx

p = argparse.ArgumentParser()
p.add_argument("--base", default="http://localhost:8000")
p.add_argument("--orders", type=int, default=200)
p.add_argument("--riders", type=int, default=100)
p.add_argument("--restaurants", type=int, default=20)
p.add_argument("--customers", type=int, default=50)
p.add_argument("--capacity", type=int, default=2)
p.add_argument("--duration", type=float, default=120, help="seconds over which orders arrive")
p.add_argument("--timeout", type=float, default=420)
p.add_argument("--ignore", type=float, default=0.03, help="share of offers left to expire")
p.add_argument("--watch", type=int, default=5, help="orders to follow over SSE")
p.add_argument("--secret", default="whsec_aiopen_r2_test")
args = p.parse_args()

LAT, LNG = 16.5062, 80.6480
accepted: dict[str, set] = defaultdict(set)   # order -> riders whose accept succeeded
delivered: set[str] = set()
created: set[str] = set()
errors: Counter = Counter()
events: Counter = Counter()
latency: dict[str, list] = defaultdict(list)
max_carried = 0


def auth(actor):
    return {"Authorization": f"Bearer {actor['token']}"}


async def call(http, label, method, url, ok=(200, 201), **kw):
    started = time.perf_counter()
    try:
        res = await http.request(method, url, **kw)
    except httpx.HTTPError as e:
        errors[f"{label}: {type(e).__name__}"] += 1
        return None
    latency[label].append(time.perf_counter() - started)
    if res.status_code not in ok:
        errors[f"{label}: {res.status_code} {res.text[:80]}"] += 1
        return None
    return res.json()


async def rider(http, me, stop):
    global max_carried
    pos = [LAT + random.uniform(-0.02, 0.02), LNG + random.uniform(-0.02, 0.02)]
    jobs: dict[str, dict] = {}
    ignored: set[str] = set()
    base = f"/api/riders/{me['id']}"
    tick = random.randrange(5)  # spread the pings out
    while not stop.is_set():
        started = time.monotonic()
        if tick % 5 == 0:
            await call(http, "ping", "POST", f"{base}/location", json={"lat": pos[0], "lng": pos[1]},
                       headers=auth(me))
        offers = await call(http, "offers", "GET", f"{base}/offers", headers=auth(me))
        for offer in (offers or {}).get("offers", []):
            if offer["offer_id"] in ignored:
                continue
            if random.random() < args.ignore:
                ignored.add(offer["offer_id"])
                continue
            done = await call(http, "accept", "POST", f"{base}/offers/{offer['offer_id']}/accept",
                              headers=auth(me))
            if done:
                order_id = offer["order_id"]
                accepted[order_id].add(me["id"])
                order = await call(http, "get", "GET", f"/api/orders/{order_id}", headers=auth(me))
                if order:
                    jobs[order_id] = {"picked": False, "pickup": order["pickup"], "drop": order["dropoff"]}
                    max_carried = max(max_carried, len(jobs))
        if jobs:
            order_id, job = next(iter(jobs.items()))
            goal = job["drop"] if job["picked"] else job["pickup"]
            dlat, dlng = goal["lat"] - pos[0], goal["lng"] - pos[1]
            dist = math.hypot(dlat, dlng)
            step = 0.002  # about 200 m per tick
            if dist > step:
                pos[0] += dlat / dist * step
                pos[1] += dlng / dist * step
            else:
                pos[0], pos[1] = goal["lat"], goal["lng"]
                new = "DELIVERED" if job["picked"] else "PICKED_UP"
                if await call(http, "status", "POST", f"/api/orders/{order_id}/status",
                              json={"status": new}, headers=auth(me)):
                    if job["picked"]:
                        delivered.add(order_id)
                        del jobs[order_id]
                    else:
                        job["picked"] = True
        tick += 1
        await asyncio.sleep(max(0, 1 - (time.monotonic() - started)))


async def watch(http, order_id, customer):
    try:
        async with http.stream("GET", f"/api/orders/{order_id}/track", headers=auth(customer),
                               timeout=httpx.Timeout(10, read=None)) as res:
            async for line in res.aiter_lines():
                if line.startswith("event: "):
                    events[line[7:]] += 1
    except httpx.HTTPError as e:
        errors[f"track: {type(e).__name__}"] += 1


async def place(http, restaurants, customers, watchers):
    shop, customer = random.choice(restaurants), random.choice(customers)
    headers = {**auth(customer), "Idempotency-Key": str(uuid.uuid4())}
    body = {"restaurant_id": shop["id"], "items": [{"name": "Biryani", "qty": 1, "price": 250}]}
    order = await call(http, "create", "POST", "/api/orders", json=body, headers=headers)
    if not order:
        return
    created.add(order["id"])
    if random.random() < 0.1:  # a client retry must return the same order
        again = await call(http, "retry", "POST", "/api/orders", json=body, headers=headers)
        if again and again["id"] != order["id"]:
            errors["duplicate order created"] += 1
    if len(watchers) < args.watch:
        watchers.append(asyncio.create_task(watch(http, order["id"], customer)))

    raw = json.dumps({"id": str(uuid.uuid4()), "type": "payment.succeeded",
                      "data": {"order_id": order["id"], "amount": order["total"]}}).encode()
    now = int(time.time())
    mac = hmac.new(args.secret.encode(), f"{now}.".encode() + raw, hashlib.sha256).hexdigest()
    if not await call(http, "webhook", "POST", "/api/payments/webhook", content=raw,
                      headers={"X-Signature": f"t={now},v1={mac}"}):
        return
    for new in ("ACCEPTED", "READY"):
        await call(http, "status", "POST", f"/api/orders/{order['id']}/status",
                   json={"status": new}, headers=auth(shop))


async def main():
    limits = httpx.Limits(max_connections=200, max_keepalive_connections=100)
    async with httpx.AsyncClient(base_url=args.base, timeout=30, limits=limits) as http:
        res = await http.post("/api/eval/actors", json={
            "riders": args.riders, "restaurants": args.restaurants, "customers": args.customers,
            "near": {"lat": LAT, "lng": LNG}, "rider_capacity": args.capacity})
        res.raise_for_status()
        actors = res.json()

        stop, watchers, placing = asyncio.Event(), [], []
        riders = [asyncio.create_task(rider(http, r, stop)) for r in actors["riders"]]
        await asyncio.sleep(5)  # let everyone come online
        started = time.monotonic()
        for n in range(args.orders):
            placing.append(asyncio.create_task(
                place(http, actors["restaurants"], actors["customers"], watchers)))
            await asyncio.sleep(max(0, started + (n + 1) * args.duration / args.orders - time.monotonic()))
        await asyncio.gather(*placing)

        while len(delivered) < len(created) and time.monotonic() - started < args.timeout:
            await asyncio.sleep(2)
            print(f"\rdelivered {len(delivered)}/{len(created)}", end="", flush=True)
        stop.set()
        await asyncio.gather(*riders)
        if watchers:
            _, still_open = await asyncio.wait(watchers, timeout=5)
            for task in still_open:
                task.cancel()

    double = sum(len(who) > 1 for who in accepted.values())
    print(f"\n\ncreated            {len(created)}/{args.orders}")
    print(f"delivered          {len(delivered)}")
    print(f"took               {time.monotonic() - started:.0f}s")
    print(f"double assigned    {double}")
    print(f"max carried        {max_carried} (capacity {args.capacity})")
    print(f"tracking events    {dict(events)}")
    for label, times in sorted(latency.items()):
        times.sort()
        print(f"  {label:8} n={len(times):6} p50={times[len(times) // 2] * 1000:5.0f}ms "
              f"p95={times[int(len(times) * 0.95)] * 1000:5.0f}ms")
    print(f"errors             {dict(errors) or 'none'}")
    ok = double == 0 and max_carried <= args.capacity and len(delivered) == args.orders
    print("PASS" if ok else "FAIL")
    sys.exit(0 if ok else 1)


asyncio.run(main())
