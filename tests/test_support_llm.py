"""The AI path with a scripted model: no network or API key needed."""
import json

import httpx
import pytest

from app import config, support
from conftest import auth


def fake_model(monkeypatch, order_id: str, reply: str, use_tool: bool = True):
    def handler(request: httpx.Request):
        messages = json.loads(request.content)["messages"]
        if use_tool and messages[-1]["role"] != "tool":
            call = {"id": "c1", "type": "function",
                    "function": {"name": "get_order", "arguments": json.dumps({"order_id": order_id})}}
            message = {"role": "assistant", "content": None, "tool_calls": [call]}
        else:
            message = {"role": "assistant", "content": reply}
        return httpx.Response(200, json={"choices": [{"message": message}]})

    real = httpx.AsyncClient
    monkeypatch.setattr(config, "LLM_API_KEY", "test-key")
    monkeypatch.setattr(support.httpx, "AsyncClient",
                        lambda **kw: real(transport=httpx.MockTransport(handler), **kw))


@pytest.mark.parametrize("reply,use_tool,source", [
    ("Your order is placed and waiting for the restaurant.", True, "llm"),
    ("Good news, your order has been delivered!", True, "rules"),   # invented status
    ("Your order is on the way.", False, "rules"),                  # never looked it up
])
async def test_model_answers_must_be_grounded(world, client, monkeypatch, reply, use_tool, source):
    await world.actors()
    order = await world.order()
    fake_model(monkeypatch, order["id"], reply, use_tool)
    res = await client.post("/api/support/ask", json={"question": "where is it?"},
                            headers=auth(world.customers[0]))
    assert res.json()["source"] == source and res.json()["status"] == "PLACED"
