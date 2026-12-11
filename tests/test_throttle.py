"""Hosted-mode turn limits."""

import asyncio
from datetime import datetime, timezone
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

import datasight.web.app as web_app
from datasight.user_store import ProjectDB, QueryLogStore
from datasight.web.throttle import TurnLimiter, TurnRefused


def refused(limiter: TurnLimiter, user: str, databases=()) -> str | None:
    """Why ``user`` may not start a turn, or None (the turn stays reserved)."""
    try:
        limiter.admit(user, databases)
    except TurnRefused as e:
        return str(e)
    return None


def test_one_turn_at_a_time_per_user():
    limiter = TurnLimiter()
    alice = limiter.admit("alice")
    # Admission reserves at once, so an overlapping request is refused.
    assert "already" in (refused(limiter, "alice") or "")
    assert refused(limiter, "bob") is None
    limiter.release(alice)
    assert refused(limiter, "alice") is None


def test_only_a_reservation_whose_stream_never_ran_expires():
    limiter = TurnLimiter()
    unstarted = limiter.admit("alice")
    unstarted.admitted -= 31 * 60
    newer = limiter.admit("alice")
    # The expired one's late release must not free the newer reservation.
    limiter.release(unstarted)
    assert "already" in (refused(limiter, "alice") or "")
    newer.started = True
    newer.admitted -= 31 * 60  # a long-running stream keeps its reservation
    assert "already" in (refused(limiter, "alice") or "")
    limiter.release(newer)
    assert refused(limiter, "alice") is None


def test_turns_per_minute(monkeypatch):
    monkeypatch.setenv("DATASIGHT_TURNS_PER_MINUTE", "2")
    limiter = TurnLimiter()
    for _ in range(2):
        limiter.release(limiter.admit("alice"))
    assert "2 questions per minute" in (refused(limiter, "alice") or "")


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
    limiter.release(limiter.admit("alice", [database]))
    _log_cost(database, "alice", 0.5)
    assert "budget" in (refused(limiter, "alice", [database]) or "")
    assert "budget" in (refused(limiter, "bob", [database]) or "")
    assert refused(limiter, "carol", [database]) is None


def test_daily_budget_spans_project_databases(tmp_path, monkeypatch):
    monkeypatch.setenv("DATASIGHT_MAX_COST_USD_PER_USER_PER_DAY", "1.00")
    databases = [tmp_path / "a.db", tmp_path / "b.db", tmp_path / "missing.db"]
    for database in databases[:2]:
        _log_cost(database, "alice", 0.6)
    limiter = TurnLimiter()
    # A database listed twice counts once, and a missing one counts nothing.
    limiter.release(limiter.admit("alice", [databases[0], databases[0], databases[2]]))
    assert "budget" in (refused(limiter, "alice", databases) or "")
    assert not databases[2].exists()


async def test_turns_queue_when_slots_are_full(monkeypatch):
    monkeypatch.setenv("DATASIGHT_MAX_CONCURRENT_TURNS", "1")
    limiter = TurnLimiter()
    assert limiter.queue_position() == 0
    release = asyncio.Event()

    async def hold(user):
        async with limiter.turn() as (_, slot):
            await slot
            await release.wait()

    first = asyncio.create_task(hold("alice"))
    await asyncio.sleep(0)
    assert limiter.queue_position() == 1
    second = asyncio.create_task(hold("bob"))
    await asyncio.sleep(0)
    assert limiter.queue_position() == 2
    second.cancel()  # a client that gives up while waiting leaves the line
    await asyncio.sleep(0.01)
    assert limiter.queue_position() == 1
    release.set()
    await first
    assert limiter.queue_position() == 0


async def test_queue_order_is_arrival_order(monkeypatch):
    """A turn's place is taken before it tells the client, which may suspend."""
    monkeypatch.setenv("DATASIGHT_MAX_CONCURRENT_TURNS", "1")
    limiter = TurnLimiter()
    order: list[str] = []
    release = asyncio.Event()

    async def ask(user, delay):
        async with limiter.turn() as (position, slot):
            await asyncio.sleep(delay)  # sending the "queued" event
            await slot
            order.append(f"{user}:{position}")
            await release.wait()

    tasks = [
        asyncio.create_task(ask("alice", 0)),
        asyncio.create_task(ask("bob", 0.05)),  # slow to send its event
        asyncio.create_task(ask("carol", 0)),
    ]
    await asyncio.sleep(0.1)
    release.set()
    await asyncio.gather(*tasks)
    assert order == ["alice:0", "bob:1", "carol:2"]


def test_hosted_chat_returns_429_while_a_turn_runs(monkeypatch, tmp_path):
    monkeypatch.setenv("DATASIGHT_HOSTED", "1")
    monkeypatch.setenv("DATASIGHT_PROJECTS", str(tmp_path))
    limiter = TurnLimiter()
    limiter.admit("alice")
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
    assert refused(limiter, "alice") is None  # the summary's turn was released
    database = ProjectDB(Path(project_dir, ".datasight", "datasight.db"))
    costs = [e for e in QueryLogStore(database, None).recent() if e.get("type") == "cost"]
    assert [c["user_question"] for c in costs] == ["(dataset summary)"]
    assert database.owners() == ["alice"]


@pytest.mark.parametrize("ending", ["error", "client_left"])
async def test_a_turn_that_ends_early_still_logs_its_cost(monkeypatch, ending):
    """Otherwise cancelling after a tool call would spend without counting to the budget."""
    from typing import Any, cast

    from datasight.exceptions import LLMError
    from datasight.llm import LLMClient, LLMResponse, ToolUseBlock, Usage
    from tests._llm_fakes import StreamFromCreate

    class ToolThenFail(StreamFromCreate):
        calls = 0

        async def create_message(self, **kwargs):  # noqa: ARG002
            self.calls += 1
            if self.calls > 1:
                msg = "provider down"
                raise LLMError(msg)
            return LLMResponse(
                content=[ToolUseBlock(id="t1", name="run_sql", input={"sql": "SELECT 1"})],
                stop_reason="tool_use",
                usage=Usage(input_tokens=1000, output_tokens=100),
            )

    class CostLog:
        def __init__(self):
            self.entries = []

        def log_cost(self, **entry):
            self.entries.append(entry)

    async def run_tool(*args, **kwargs):  # noqa: ARG001
        return "1 row", "", None, None, None

    monkeypatch.setattr(web_app, "execute_tool_web", run_tool)
    state = web_app.AppState()
    state.llm_client = cast(LLMClient, ToolThenFail())
    cost_log = CostLog()
    monkeypatch.setattr(web_app.AppState, "query_logger", property(lambda self: cost_log))
    events = cast(Any, web_app.generate_chat_response("How much coal?", "s1", state))
    if ending == "error":
        _ = [event async for event in events]
    else:
        async for event in events:
            if event.startswith("event: tool_start"):
                break
        await events.aclose()  # the client left during the tool call
    assert [(e["api_calls"], e["input_tokens"]) for e in cost_log.entries] == [(1, 1000)]
