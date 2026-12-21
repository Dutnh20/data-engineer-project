"""a2a_delegate over MCP: request sent to the A2A gateway, answer extraction, typed failures, EP/BVA (R24, R28, R29)."""

import asyncio
import json

import httpx
import pytest
from pydantic import ValidationError

from app.main import Settings
from conftest import CALL, mcp_session, sample, task

TOOL = "a2a_delegate"


async def delegate(app, **args):
    async with mcp_session(app) as session:
        return await session.call_tool(TOOL, {"agent": "data-agent", "task": "Khách 7 có mấy đơn?"} | args)


@pytest.mark.parametrize("agent", ["data-agent", "ml-rag-agent"])
async def test_sends_the_task_and_returns_the_answer(app, gateway, agent):
    labels = {"server": "a2a-delegate", "tool": TOOL, "caller": "coordinator", "status": "ok"}
    before = sample("edai_mcp_tool_calls_total", **labels)

    result = await delegate(app, agent=agent, task="  Khách 7 có mấy đơn?  ")

    assert not result.is_error
    assert result.structured_content == {"agent": agent, "answer": f"answer of {agent}", "task_id": "task-1"}
    request = gateway[agent].calls.last.request
    assert request.headers["authorization"] == "Bearer k-coordinator"
    assert request.headers["a2a-version"] == "1.0"
    body = json.loads(request.content)
    message = body["params"]["message"]
    assert (body["jsonrpc"], body["id"], body["method"]) == ("2.0", "1", "SendMessage")
    assert message.pop("messageId")
    assert message == {"role": "ROLE_USER", "parts": [{"text": "Khách 7 có mấy đơn?"}]}
    assert sum(route.call_count for route in gateway.routes) == 1  # one hop, no retry on success
    assert sample("edai_mcp_tool_calls_total", **labels) == before + 1


async def test_each_call_is_a_new_message(app, gateway):
    async with mcp_session(app) as session:
        for _ in range(2):
            await session.call_tool(TOOL, {"agent": "data-agent", "task": "x"})
    ids = {json.loads(c.request.content)["params"]["message"]["messageId"] for c in gateway["data-agent"].calls}
    assert len(ids) == 2


LOST = httpx.Response(200, json={"jsonrpc": "2.0", "id": "1", "error": {"code": -32603}})  # its worker was scaled down


async def test_a_lost_task_is_sent_once_more(app, gateway):
    route = gateway["data-agent"]
    route.mock(side_effect=[LOST, httpx.Response(200, json=task([{"text": "23 đơn"}]))])
    assert (await delegate(app)).structured_content["answer"] == "23 đơn"
    first, second = (json.loads(call.request.content)["params"]["message"] for call in route.calls)
    assert first["parts"] == second["parts"] and first["messageId"] != second["messageId"]


@pytest.mark.parametrize(("reply", "attempts"), [
    pytest.param({"return_value": LOST}, 2, id="still-lost"),
    pytest.param({"return_value": httpx.Response(200, json=task([{"text": "x"}], state="TASK_STATE_FAILED"))}, 1,
                 id="the-agent-gave-up"),
    pytest.param({"side_effect": httpx.ReadError("reset")}, 2, id="connection-lost"),
])
async def test_attempts_are_bounded(app, gateway, reply, attempts):
    gateway["data-agent"].mock(**reply)
    assert (await delegate(app)).is_error
    assert gateway["data-agent"].call_count == attempts


async def test_a_hung_agent_is_not_asked_again(app, gateway):
    calls = []

    async def hang(request):  # respx does not record a cancelled call
        calls.append(request)
        await asyncio.sleep(1)

    gateway["data-agent"].mock(side_effect=hang)
    assert (await delegate(app)).is_error
    assert len(calls) == 1  # the time budget covers both attempts


async def slow_agent(request):
    await asyncio.sleep(1)


@pytest.mark.parametrize(("reply", "error_type", "message"), [
    pytest.param({"side_effect": slow_agent}, "upstream_timeout", "did not answer in time", id="hung-agent"),
    pytest.param({"side_effect": httpx.ConnectError("refused")}, "upstream_5xx", "is unavailable", id="gateway-down"),
    pytest.param({"return_value": httpx.Response(401, json=task([{"text": "x"}]))}, "upstream_5xx", "is unavailable",
                 id="key-rejected"),
    pytest.param({"return_value": httpx.Response(503)}, "upstream_5xx", "is unavailable", id="503"),
    pytest.param({"return_value": httpx.Response(200, json={"jsonrpc": "2.0", "id": "1", "error": {"code": -32603}})},
                 "upstream_5xx", "is unavailable", id="json-rpc-error"),
    pytest.param({"return_value": httpx.Response(200, text="<html>")}, "upstream_5xx", "is unavailable", id="not-json"),
    pytest.param({"return_value": httpx.Response(200, json=task([{"text": "half"}], state="TASK_STATE_FAILED"))},
                 "upstream_5xx", "could not finish", id="task-failed"),
    pytest.param({"return_value": httpx.Response(200, json=task([{"text": "?"}], state="TASK_STATE_INPUT_REQUIRED"))},
                 "upstream_5xx", "could not finish", id="input-required"),
    pytest.param({"return_value": httpx.Response(200, json=task(CALL))}, "upstream_5xx", "could not finish",
                 id="no-text"),
    pytest.param({"return_value": httpx.Response(200, json=task([{"text": " \n"}]))}, "upstream_5xx",
                 "could not finish", id="blank-text"),
])
async def test_failures_are_typed(app, gateway, reply, error_type, message):
    before = sample("edai_mcp_tool_errors_total", tool=TOOL, error_type=error_type)
    gateway["data-agent"].mock(**reply)
    result = await delegate(app)
    assert result.is_error and f"data-agent {message}" in result.content[0].text
    assert "k-coordinator" not in result.content[0].text
    assert sample("edai_mcp_tool_errors_total", tool=TOOL, error_type=error_type) == before + 1


async def test_the_last_text_is_the_answer(app, gateway):
    gateway["data-agent"].mock(return_value=httpx.Response(200, json=task(
        [{"text": "để tôi tra cứu"}], CALL, [{"text": "23 đơn"}, {"text": "7 ngày"}], [{"text": ""}])))
    assert (await delegate(app)).structured_content["answer"] == "7 ngày"


@pytest.mark.parametrize(("args", "valid"), [
    pytest.param({"task": "x"}, True, id="bva-1-char"),
    pytest.param({"task": "x" * 2000}, True, id="bva-2000-chars"),
    pytest.param({"task": "x" * 2001}, False, id="bva-2001-chars"),
    pytest.param({"task": ""}, False, id="bva-empty"),
    pytest.param({"task": "   "}, False, id="ep-blank"),
    pytest.param({"task": None}, False, id="ep-null"),
    pytest.param({"agent": "coordinator"}, False, id="ep-not-a-specialist"),
    pytest.param({"agent": "../admin"}, False, id="ep-path"),
    pytest.param({"agent": ""}, False, id="ep-empty-agent"),
])
async def test_input(app, gateway, args, valid):
    result = await delegate(app, **args)
    assert result.is_error != valid
    assert gateway["data-agent"].called == valid  # invalid input never reaches the gateway


@pytest.mark.parametrize(("fields", "valid"), [
    pytest.param({}, True, id="ep-default"),
    pytest.param({"a2a_timeout_s": 0}, False, id="bva-timeout-zero"),
    pytest.param({"a2a_timeout_s": 600}, True, id="bva-timeout-max"),
    pytest.param({"a2a_timeout_s": 600.1}, False, id="bva-timeout-above-max"),
    pytest.param({"a2a_key": ""}, False, id="bva-key-empty"),
])
def test_settings_bounds(fields, valid):
    if valid:
        assert "k-secret" not in repr(Settings(**{"a2a_key": "k-secret"} | fields))
    else:
        with pytest.raises(ValidationError):
            Settings(**{"a2a_key": "k-secret"} | fields)


def test_a_missing_key_stops_start_up(monkeypatch):
    monkeypatch.delenv("EDAI_A2A_KEY", raising=False)
    with pytest.raises(ValidationError):
        Settings()
