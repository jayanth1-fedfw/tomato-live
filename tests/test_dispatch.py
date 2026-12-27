import asyncio

from app import db, dispatch

INVARIANTS = """
SELECT
 (SELECT count(*) FROM (SELECT order_id FROM offers WHERE status IN ('PENDING','ACCEPTED')
                        GROUP BY order_id HAVING count(*) > 1) x) AS double_assigned,
 (SELECT count(*) FROM riders WHERE load > capacity) AS over_capacity,
 (SELECT count(*) FROM riders r WHERE r.load <>
    (SELECT count(*) FROM offers f WHERE f.rider_id=r.id AND f.status IN ('PENDING','ACCEPTED'))) AS load_drift
"""


async def assert_invariants():
    row = await db.pool.fetchrow(INVARIANTS)
    assert dict(row) == {"double_assigned": 0, "over_capacity": 0, "load_drift": 0}


async def test_parallel_dispatch_never_double_assigns(world):
    await world.actors(riders=10, capacity=2)
    for rider in world.riders:
        await world.ping(rider)
    orders = [await world.ready_order() for _ in range(40)]

    # every order dispatched five times at once, like five competing workers
    await asyncio.gather(*(dispatch.dispatch_order(o["id"]) for o in orders for _ in range(5)))
    # orders skipped only because a rider was momentarily locked get another pass
    for o in orders:
        await dispatch.dispatch_order(o["id"])

    await assert_invariants()
    assert await db.pool.fetchval("SELECT count(*) FROM offers") == 20  # 10 riders x 2


async def test_concurrent_accepts_assign_once(world):
    await world.actors(riders=2)
    near, other = world.riders
    await world.ping(near)
    order = await world.ready_order()
    await dispatch.dispatch_order(order["id"])
    offer = (await world.offers(near))[0]["offer_id"]

    results = await asyncio.gather(*(world.accept(near, offer) for _ in range(10)))
    assert all(r.status_code == 200 for r in results)
    assert (await world.accept(other, offer)).status_code == 404
    assert await db.pool.fetchval("SELECT count(*) FROM order_events WHERE event='ASSIGNED'") == 1
    await assert_invariants()


async def test_accept_after_timeout_is_rejected_and_moves_on(world):
    await world.actors(riders=2)
    first, second = world.riders
    await world.ping(first)
    order = await world.ready_order()
    await dispatch.dispatch_order(order["id"])
    offer = (await world.offers(first))[0]["offer_id"]
    await world.ping(second, lat=16.52)  # farther away

    await db.pool.execute("UPDATE offers SET expires_at = clock_timestamp() - interval '1 second'")
    late = await world.accept(first, offer)
    assert late.status_code == 409 and late.json()["error"]["code"] == "OFFER_EXPIRED"

    assert await dispatch.expire_offers() == 1
    await dispatch.dispatch_order(order["id"])
    assert await world.offers(first) == []
    assert len(await world.offers(second)) == 1
    assert (await world.accept(first, offer)).status_code == 409
    await assert_invariants()


async def test_accept_racing_expiry_has_one_winner(world):
    await world.actors(riders=1)
    rider = world.riders[0]
    await world.ping(rider)
    order = await world.ready_order()
    await dispatch.dispatch_order(order["id"])
    offer = (await world.offers(rider))[0]["offer_id"]
    await db.pool.execute("UPDATE offers SET expires_at = clock_timestamp() + interval '30 milliseconds'")
    await asyncio.sleep(0.025)
    accepted, expired = await asyncio.gather(world.accept(rider, offer), dispatch.expire_offers())
    assert not (accepted.status_code == 200 and expired == 1)
    await assert_invariants()


async def test_silent_rider_is_offline(world):
    await world.actors(riders=1)
    rider = world.riders[0]
    await world.ping(rider)
    await db.r.zadd("riders:seen", {rider["id"]: 0})  # last heard long ago
    order = await world.ready_order()
    assert await dispatch.dispatch_order(order["id"]) is None
    assert await dispatch.drop_offline_riders() == 1


async def test_cancel_and_delivery_free_capacity(world):
    await world.actors(riders=1, capacity=1)
    rider = world.riders[0]
    await world.ping(rider)
    order = await world.ready_order()
    await dispatch.dispatch_order(order["id"])
    await world.accept(rider, (await world.offers(rider))[0]["offer_id"])
    assert (await world.status(order, "PICKED_UP", rider)).status_code == 200
    assert (await world.status(order, "DELIVERED", rider)).status_code == 200
    assert await db.pool.fetchval("SELECT load FROM riders") == 0
    await assert_invariants()
