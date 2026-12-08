"""Hosted-mode turn limits."""

import asyncio
import json
from datetime import datetime, timezone
from pathlib import Path

from fastapi.testclient import TestClient

import datasight.web.app as web_app
from datasight.web.throttle import TurnLimiter


def test_one_turn_at_a_time_per_user():
    limiter = TurnLimiter()
    assert limiter.admit("alice") is None
    # Admission reserves at once, so an overlapping request is refused.
    assert "already" in (limiter.admit("alice") or "")
    assert limiter.admit("bob") is None
    limiter.release("alice")
    assert limiter.admit("alice") is None


def test_a_reservation_whose_stream_never_ran_expires(monkeypatch):
    limiter = TurnLimiter()
    assert limiter.admit("alice") is None
    limiter._active["alice"] -= 31 * 60
    assert limiter.admit("alice") is None


def test_turns_per_minute(monkeypatch):
    monkeypatch.setenv("DATASIGHT_TURNS_PER_MINUTE", "2")
    limiter = TurnLimiter()
    for _ in range(2):
        assert limiter.admit("alice") is None
        limiter.release("alice")
    assert "2 questions per minute" in (limiter.admit("alice") or "")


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
    assert limiter.admit("alice", [log]) is None
    limiter.release("alice")
    cost("alice", 0.5)  # read incrementally on the next check
    assert "budget" in (limiter.admit("alice", [log]) or "")
    assert "budget" in (limiter.admit("bob", [log]) or "")
    assert limiter.admit("carol", [log]) is None


def test_daily_budget_spans_project_logs(tmp_path, monkeypatch):
    monkeypatch.setenv("DATASIGHT_MAX_COST_USD_PER_USER_PER_DAY", "1.00")
    today = datetime.now(timezone.utc).isoformat()
    logs = [tmp_path / "a.jsonl", tmp_path / "b.jsonl"]
    for log in logs:
        entry = {"type": "cost", "user": "alice", "timestamp": today, "estimated_cost": 0.6}
        log.write_text(json.dumps(entry) + "\n", encoding="utf-8")
    limiter = TurnLimiter()
    assert limiter.admit("alice", logs[:1] * 2) is None  # a log listed twice counts once
    limiter.release("alice")
    assert "budget" in (limiter.admit("alice", logs) or "")


async def test_turns_queue_when_slots_are_full(monkeypatch):
    monkeypatch.setenv("DATASIGHT_MAX_CONCURRENT_TURNS", "1")
    limiter = TurnLimiter()
    assert limiter.queue_position() == 0
    release = asyncio.Event()

    async def hold(user):
        async with limiter.turn():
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


def test_hosted_chat_returns_429_while_a_turn_runs(monkeypatch, tmp_path):
    monkeypatch.setenv("DATASIGHT_HOSTED", "1")
    monkeypatch.setenv("DATASIGHT_PROJECTS", str(tmp_path))
    limiter = TurnLimiter()
    assert limiter.admit("alice") is None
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


def test_hosted_summary_logs_its_cost_and_frees_the_turn(monkeypatch, project_dir):
    from typing import cast

    from datasight.llm import LLMClient, LLMResponse, TextBlock, Usage
    from tests._llm_fakes import StreamFromCreate

    class SummaryLLM(StreamFromCreate):
        async def create_message(self, **kwargs):  # noqa: ARG002
            return LLMResponse(
                content=[TextBlock(text="Generation by fuel type.")],
                stop_reason="end_turn",
                usage=Usage(input_tokens=100, output_tokens=50),
            )

    monkeypatch.setenv("DATASIGHT_HOSTED", "1")
    monkeypatch.setenv("DATASIGHT_PROJECTS", project_dir)
    limiter = TurnLimiter()
    monkeypatch.setattr(web_app, "_turn_limiter", limiter)
    alice = {"X-Datasight-User": "alice"}
    try:
        with TestClient(web_app.app) as client:
            client.post("/api/projects/load", headers=alice, json={"path": project_dir})
            web_app._user_states["alice"].llm_client = cast(LLMClient, SummaryLLM())
            response = client.get("/api/summarize", headers=alice)
    finally:
        for state in web_app._user_states.values():
            state.clear_project()
        web_app._user_states.clear()
        for shared in web_app._shared_projects.values():
            shared["sql_runner"].close()
        web_app._shared_projects.clear()
    assert "event: done" in response.text
    assert limiter.admit("alice") is None  # the summary's turn was released
    log = Path(project_dir, ".datasight", "query_log.jsonl").read_text(encoding="utf-8")
    costs = [json.loads(line) for line in log.splitlines() if '"cost"' in line]
    assert [(c["user"], c["user_question"]) for c in costs] == [("alice", "(dataset summary)")]
