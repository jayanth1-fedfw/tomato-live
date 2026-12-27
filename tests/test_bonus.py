from app import config, dispatch
from conftest import LAT, auth


async def test_batches_second_order_to_rider_already_collecting(world, monkeypatch):
    monkeypatch.setattr(config, "BATCHING", True)
    await world.actors(riders=2)
    busy, idle = world.riders
    await world.ping(busy)
    first = await world.ready_order()
    await dispatch.dispatch_order(first["id"])
    await world.accept(busy, (await world.offers(busy))[0]["offer_id"])

    await world.ping(busy, lat=LAT + 0.02)  # now the idle rider is nearer
    await world.ping(idle)
    second = await world.ready_order()
    await dispatch.dispatch_order(second["id"])
    assert [o["order_id"] for o in await world.offers(busy)] == [second["id"]]
    assert await world.offers(idle) == []


async def test_support_is_rate_limited(world, client):
    await world.actors()
    codes = [(await client.post("/api/support/ask", json={"question": "where?"},
                                headers=auth(world.customers[0]))).status_code for _ in range(45)]
    assert codes[0] == 200 and 429 in codes
