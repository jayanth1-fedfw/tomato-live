import os
import uuid

# must be set before the app is imported
os.environ["DATABASE_URL"] = os.getenv("TEST_DATABASE_URL", "postgresql://tomato:tomato@localhost:5432/tomato_test")
os.environ["REDIS_URL"] = os.getenv("TEST_REDIS_URL", "redis://localhost:6379/15")
os.environ.update(EVAL_ENABLED="true", RUN_WORKER="false", LLM_API_KEY="", BATCHING="false")

import asyncpg
import httpx
import pytest

from app import config, db
from app.main import app

LAT, LNG = 16.5062, 80.6480


@pytest.fixture(scope="session", autouse=True)
async def server():
    name = config.DATABASE_URL.rsplit("/", 1)[1]
    assert name.endswith("_test"), "tests wipe the database, so its name must end in _test"
    admin = await asyncpg.connect(config.DATABASE_URL.rsplit("/", 1)[0] + "/postgres")
    if not await admin.fetchval("SELECT 1 FROM pg_database WHERE datname=$1", name):
        await admin.execute(f'CREATE DATABASE "{name}"')
    await admin.close()
    async with app.router.lifespan_context(app):
        yield


@pytest.fixture(autouse=True)
async def clean(server):
    await db.pool.execute("TRUNCATE users,riders,orders,offers,order_events,webhook_events CASCADE")
    await db.r.flushdb()


@pytest.fixture
async def client():
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as c:
        yield c


def auth(actor):
    return {"Authorization": f"Bearer {actor['token']}"}


class World:
    def __init__(self, client):
        self.c = client

    async def actors(self, riders=1, restaurants=1, customers=1, capacity=2):
        res = await self.c.post("/api/eval/actors", json={
            "riders": riders, "restaurants": restaurants, "customers": customers,
            "near": {"lat": LAT, "lng": LNG}, "rider_capacity": capacity})
        data = res.json()
        self.riders, self.restaurants, self.customers = data["riders"], data["restaurants"], data["customers"]
        return self

    async def ping(self, rider, lat=LAT, lng=LNG):
        res = await self.c.post(f"/api/riders/{rider['id']}/location", json={"lat": lat, "lng": lng},
                                headers=auth(rider))
        assert res.status_code == 200

    async def order(self, key=None):
        res = await self.c.post("/api/orders", json={"restaurant_id": self.restaurants[0]["id"]},
                                headers={**auth(self.customers[0]), "Idempotency-Key": key or str(uuid.uuid4())})
        assert res.status_code == 201, res.text
        return res.json()

    async def pay(self, order, event_id=None, secret=config.WEBHOOK_SECRET, age=0, amount=None):
        import json, time
        from app.payments import sign
        raw = json.dumps({"id": event_id or str(uuid.uuid4()), "type": "payment.succeeded",
                          "data": {"order_id": order["id"], "amount": amount or order["total"]}}).encode()
        return await self.c.post("/api/payments/webhook", content=raw,
                                 headers={"X-Signature": sign(raw, int(time.time()) - age, secret)})

    async def status(self, order, new, actor):
        return await self.c.post(f"/api/orders/{order['id']}/status", json={"status": new}, headers=auth(actor))

    async def ready_order(self):
        order = await self.order()
        assert (await self.pay(order)).status_code == 200
        for new in ("ACCEPTED", "READY"):
            assert (await self.status(order, new, self.restaurants[0])).status_code == 200
        return order

    async def offers(self, rider):
        return (await self.c.get(f"/api/riders/{rider['id']}/offers", headers=auth(rider))).json()["offers"]

    async def accept(self, rider, offer_id):
        return await self.c.post(f"/api/riders/{rider['id']}/offers/{offer_id}/accept", headers=auth(rider))


@pytest.fixture
def world(client):
    return World(client)
