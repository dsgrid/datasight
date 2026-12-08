"""Hosted-mode turn limits."""

import asyncio
import json
from datetime import datetime, timezone

from fastapi.testclient import TestClient

import datasight.web.app as web_app
from datasight.web.throttle import TurnLimiter


async def test_one_turn_at_a_time_per_user():
    limiter = TurnLimiter()
    async with limiter.turn("alice"):
        assert "already" in (limiter.refusal("alice", None) or "")
        assert limiter.refusal("bob", None) is None
    assert limiter.refusal("alice", None) is None


async def test_turns_per_minute(monkeypatch):
    monkeypatch.setenv("DATASIGHT_TURNS_PER_MINUTE", "2")
    limiter = TurnLimiter()
    for _ in range(2):
        assert limiter.refusal("alice", None) is None
        async with limiter.turn("alice"):
            pass
    assert "2 questions per minute" in (limiter.refusal("alice", None) or "")


def test_daily_budget_from_query_log(tmp_path, monkeypatch):
    monkeypatch.setenv("DATASIGHT_MAX_COST_USD_PER_USER_PER_DAY", "1.00")
    log = tmp_path / "query_log.jsonl"
    today = datetime.now(timezone.utc).isoformat()

    def cost(user, amount, timestamp=today):
        entry = {"type": "cost", "user": user, "timestamp": timestamp, "estimated_cost": amount}
        with open(log, "a", encoding="utf-8") as f:
            f.write(json.dumps(entry) + "\n")

    cost("alice", 0.6)
    cost("alice", 5.0, timestamp="2020-01-01T00:00:00+00:00")
    cost("bob", 5.0)
    limiter = TurnLimiter()
    assert limiter.refusal("alice", log) is None
    cost("alice", 0.5)  # read incrementally on the next check
    assert "budget" in (limiter.refusal("alice", log) or "")
    assert "budget" in (limiter.refusal("bob", log) or "")
    assert limiter.refusal("carol", log) is None


async def test_turns_queue_when_slots_are_full(monkeypatch):
    monkeypatch.setenv("DATASIGHT_MAX_CONCURRENT_TURNS", "1")
    limiter = TurnLimiter()
    assert limiter.queue_position() == 0
    release = asyncio.Event()

    async def hold(user):
        async with limiter.turn(user):
            await release.wait()

    first = asyncio.create_task(hold("alice"))
    await asyncio.sleep(0)
    assert limiter.queue_position() == 1
    second = asyncio.create_task(hold("bob"))
    await asyncio.sleep(0)
    assert limiter.queue_position() == 2
    second.cancel()  # a client that gives up while waiting leaves the line
    await asyncio.sleep(0)
    assert limiter.queue_position() == 1
    release.set()
    await first
    assert limiter.queue_position() == 0
    assert limiter.refusal("bob", None) is None


def test_hosted_chat_returns_429_while_a_turn_runs(monkeypatch, tmp_path):
    monkeypatch.setenv("DATASIGHT_HOSTED", "1")
    monkeypatch.setenv("DATASIGHT_PROJECTS", str(tmp_path))
    limiter = TurnLimiter()
    limiter._active.add("alice")
    monkeypatch.setattr(web_app, "_turn_limiter", limiter)
    with TestClient(web_app.app) as client:
        response = client.post(
            "/api/chat",
            headers={"X-Datasight-User": "alice"},
            json={"message": "How much coal?", "session_id": "s1"},
        )
    web_app._user_states.clear()
    assert response.status_code == 429
    assert "already" in response.json()["error"]
