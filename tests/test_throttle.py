"""Hosted-mode turn limits."""

import asyncio
from datetime import datetime, timezone
from pathlib import Path

from fastapi.testclient import TestClient

import datasight.web.app as web_app
from datasight.user_store import ProjectDB, QueryLogStore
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


def _log_cost(database: Path, user: str, amount: float, timestamp: str | None = None) -> None:
    timestamp = timestamp or datetime.now(timezone.utc).isoformat()
    entry = {"type": "cost", "timestamp": timestamp, "estimated_cost": amount}
    QueryLogStore(ProjectDB(database), user).add(entry)


def test_daily_budget_from_query_log(tmp_path, monkeypatch):
    monkeypatch.setenv("DATASIGHT_MAX_COST_USD_PER_USER_PER_DAY", "1.00")
    database = tmp_path / "datasight.db"
    _log_cost(database, "alice", 0.6)
    _log_cost(database, "alice", 5.0, timestamp="2020-01-01T00:00:00+00:00")
    _log_cost(database, "bob", 5.0)
    limiter = TurnLimiter()
    assert limiter.admit("alice", [database]) is None
    limiter.release("alice")
    _log_cost(database, "alice", 0.5)
    assert "budget" in (limiter.admit("alice", [database]) or "")
    assert "budget" in (limiter.admit("bob", [database]) or "")
    assert limiter.admit("carol", [database]) is None


def test_daily_budget_spans_project_databases(tmp_path, monkeypatch):
    monkeypatch.setenv("DATASIGHT_MAX_COST_USD_PER_USER_PER_DAY", "1.00")
    databases = [tmp_path / "a.db", tmp_path / "b.db", tmp_path / "missing.db"]
    for database in databases[:2]:
        _log_cost(database, "alice", 0.6)
    limiter = TurnLimiter()
    # A database listed twice counts once, and a missing one counts nothing.
    assert limiter.admit("alice", [databases[0], databases[0], databases[2]]) is None
    limiter.release("alice")
    assert "budget" in (limiter.admit("alice", databases) or "")
    assert not databases[2].exists()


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
    database = ProjectDB(Path(project_dir, ".datasight", "datasight.db"))
    costs = [e for e in QueryLogStore(database, None).recent() if e.get("type") == "cost"]
    assert [c["user_question"] for c in costs] == ["(dataset summary)"]
    assert database.owners() == ["alice"]
