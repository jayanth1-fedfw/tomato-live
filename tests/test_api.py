import asyncio

from app import db
from app.support import contradicts
from conftest import auth


async def test_idempotent_order_creation_under_concurrency(world, client):
    await world.actors()
    orders = await asyncio.gather(*(world.order(key="same-key") for _ in range(20)))
    assert len({o["id"] for o in orders}) == 1
    assert await db.pool.fetchval("SELECT count(*) FROM orders") == 1
    changed = await client.post("/api/orders", json={"restaurant_id": world.restaurants[0]["id"], "total": 5},
                                headers={**auth(world.customers[0]), "Idempotency-Key": "same-key"})
    assert changed.status_code == 409


async def test_illegal_transitions(world):
    await world.actors()
    order = await world.order()
    shop, customer = world.restaurants[0], world.customers[0]
    assert (await world.status(order, "ACCEPTED", shop)).json()["error"]["code"] == "PAYMENT_REQUIRED"
    assert (await world.status(order, "DELIVERED", shop)).status_code == 409
    assert (await world.status(order, "READY", shop)).status_code == 409
    assert (await world.status(order, "ACCEPTED", customer)).status_code == 403
    assert (await world.status(order, "CANCELLED", customer)).status_code == 200
    assert (await world.status(order, "ACCEPTED", shop)).status_code == 409


async def test_webhook_rejects_forged_stale_replayed_and_wrong_amount(world):
    await world.actors()
    order = await world.order()
    assert (await world.pay(order, secret="wrong")).status_code == 401
    assert (await world.pay(order, age=3600)).status_code == 401
    assert (await world.pay(order, amount=1)).status_code == 400
    assert (await world.pay(order, event_id="evt_1")).status_code == 200
    assert (await world.pay(order, event_id="evt_1")).status_code == 409


async def test_errors_and_roles(world, client):
    await world.actors()
    res = await client.post("/api/orders", json={}, headers=auth(world.customers[0]))
    assert res.status_code == 400 and res.json()["error"]["code"] == "VALIDATION_ERROR"
    assert (await client.get("/api/orders/nope")).status_code == 401
    assert (await client.get("/api/admin/delays", headers=auth(world.customers[0]))).status_code == 403
    rider = world.riders[0]
    bad = await client.post(f"/api/riders/{rider['id']}/location", json={"lat": 200, "lng": 0},
                            headers=auth(rider))
    assert bad.status_code == 400


async def test_register_and_login(client):
    body = {"role": "customer", "email": "a@example.com", "password": "password123", "name": "A"}
    assert (await client.post("/api/auth/register", json=body)).status_code == 201
    assert (await client.post("/api/auth/register", json=body)).status_code == 409
    assert (await client.post("/api/auth/login", json=body)).status_code == 200
    assert (await client.post("/api/auth/register", json={**body, "role": "admin"})).status_code == 400


async def test_support_answers_from_real_data(world, client):
    await world.actors(customers=2)
    order = await world.order()
    res = await client.post("/api/support/ask", json={"question": "where is my order?"},
                            headers=auth(world.customers[0]))
    assert res.json()["status"] == "PLACED" and order["id"] in res.json()["answer"]
    other = await client.post("/api/support/ask", json={"question": "where?", "order_id": order["id"]},
                              headers=auth(world.customers[1]))
    assert other.status_code == 404


def test_status_guard():
    assert contradicts("Your order has been delivered.", "PLACED")
    assert contradicts("It is on the way!", "ACCEPTED")
    assert not contradicts("Your order has not been picked up yet.", "ACCEPTED")
    assert not contradicts("It was picked up and is on its way.", "PICKED_UP")
