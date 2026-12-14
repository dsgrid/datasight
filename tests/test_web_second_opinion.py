"""Web tests for asking the second-opinion model for a second opinion."""

from __future__ import annotations

import json
import os
from collections.abc import Iterator
from typing import Any, cast

import pytest
from fastapi.testclient import TestClient

import datasight.web.app as web_app
from datasight.llm import LLMResponse, TextBlock, ThinkingBlock, ToolUseBlock, Usage
from tests._env_helpers import scrub_datasight_env
from tests._llm_fakes import StreamFromCreate


@pytest.fixture()
def isolated_web_state(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    original_env = os.environ.copy()
    scrub_datasight_env()
    web_app._state.clear_project()
    monkeypatch.setattr(web_app, "add_recent_project", lambda project_path: None)
    monkeypatch.setattr(web_app, "load_recent_projects", lambda: [])
    yield
    web_app._state.clear_project()
    os.environ.clear()
    os.environ.update(original_env)


class ScriptedLLM(StreamFromCreate):
    """Returns scripted responses and records the messages each call saw."""

    def __init__(self, responses: list[LLMResponse]) -> None:
        self.responses = list(responses)
        self.seen: list[list[dict[str, Any]]] = []
        self.system = ""

    async def create_message(self, **kwargs: Any) -> LLMResponse:
        self.seen.append([dict(m) for m in kwargs["messages"]])
        self.system = kwargs["system"]
        return self.responses.pop(0)

    async def aclose(self) -> None:
        return None


def _answer(sql: str, text: str) -> list[LLMResponse]:
    return [
        LLMResponse(
            content=[ToolUseBlock(id="t1", name="run_sql", input={"sql": sql})],
            stop_reason="tool_use",
            usage=Usage(input_tokens=5, output_tokens=10),
        ),
        LLMResponse(content=[TextBlock(text=text)], stop_reason="end_turn", usage=Usage()),
    ]


def _events(body: str) -> list[tuple[str, Any]]:
    events = []
    for block in body.strip().split("\n\n"):
        lines = dict(line.split(": ", 1) for line in block.splitlines() if ": " in line)
        if "event" in lines:
            events.append((lines["event"], json.loads(lines.get("data", "{}"))))
    return events


def _texts(messages: list[dict[str, Any]]) -> str:
    return json.dumps(messages)


def test_second_opinion_reasks_latest_question_without_first_answer(
    isolated_web_state: None, project_dir: str
) -> None:
    primary = ScriptedLLM(
        _answer("SELECT 1 AS a", "First answer.")
        + _answer("SELECT COUNT(*) AS n FROM orders", "Primary says 10 orders.")
    )
    verifier = ScriptedLLM(
        _answer("SELECT COUNT(*) AS orders FROM orders", "Second model says 10.")
    )
    with TestClient(web_app.app) as client:
        client.post("/api/projects/load", json={"path": project_dir})
        web_app._state.llm_client = cast(Any, primary)
        web_app._state.second_opinion_client = cast(Any, verifier)
        web_app._state.second_opinion_model = "second-model"
        web_app._state.second_opinion_provider = "openai"
        client.post("/api/chat", json={"message": "Warm up", "session_id": "s1"})
        client.post("/api/chat", json={"message": "How many orders?", "session_id": "s1"})
        body = client.post(
            "/api/chat",
            json={"message": "How many orders?", "session_id": "s1", "second_opinion": True},
        ).text
        conversation = client.get("/api/conversations/s1").json()

    # The second model saw the earlier turn and the question, not the answer it checks.
    first_call = _texts(verifier.seen[0])
    assert "First answer." in first_call
    assert "How many orders?" in first_call
    assert "Primary says 10 orders." not in first_call
    assert "SELECT COUNT(*) AS n FROM orders" not in first_call
    assert "Do not ask a clarifying question" in verifier.system
    assert "Do not ask a clarifying question" not in primary.system
    assert any(name == "token" for name, _ in _events(body))
    provenance = next(data for name, data in _events(body) if name == "provenance")
    assert provenance["model"] == "second-model"

    # The second opinion is a turn of its own, labeled with the model.
    users = [e["data"] for e in conversation["events"] if e["event"] == "user_message"]
    assert [u["text"] for u in users] == ["Warm up", "How many orders?", "How many orders?"]
    assert users[-1]["model"] == "second-model"
    assert "model" not in users[1]


def test_second_opinion_requires_a_model(isolated_web_state: None, project_dir: str) -> None:
    with TestClient(web_app.app) as client:
        client.post("/api/projects/load", json={"path": project_dir})
        web_app._state.llm_client = cast(Any, ScriptedLLM(_answer("SELECT 1 AS a", "One.")))
        client.post("/api/chat", json={"message": "One?", "session_id": "s1"})
        body = client.post(
            "/api/chat", json={"message": "One?", "session_id": "s1", "second_opinion": True}
        ).text
    errors = [data for name, data in _events(body) if name == "error"]
    assert "No second-opinion model configured" in errors[0]["error"]


def test_second_opinion_settings_endpoint(
    isolated_web_state: None, project_dir: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    created: list[dict[str, Any]] = []

    def fake_client(**kwargs: Any) -> ScriptedLLM:
        created.append(kwargs)
        return ScriptedLLM([LLMResponse(content=[TextBlock(text="OK")], stop_reason="end_turn")])

    monkeypatch.setattr(web_app, "create_llm_client", fake_client)
    with TestClient(web_app.app) as client:
        client.post("/api/projects/load", json={"path": project_dir})
        on = client.post(
            "/api/settings/second-opinion-llm", json={"provider": "ollama", "model": "qwen3:8b"}
        ).json()
        settings = client.get("/api/settings/llm").json()
        primary = client.post(
            "/api/settings/llm", json={"provider": "ollama", "model": "qwen3:8b"}
        ).json()
        off = client.post("/api/settings/second-opinion-llm", json={"enabled": False}).json()
    assert on["connected"] and on["model"] == "qwen3:8b"
    assert settings["second_opinion"] == {
        "enabled": True,
        "provider": "ollama",
        "model": "qwen3:8b",
    }
    assert created[-1]["model"] == "qwen3:8b"
    # Saving the primary model reports the second-opinion model too, so the UI keeps it.
    assert primary["second_opinion"] == settings["second_opinion"]
    assert off["enabled"] is False


def _second_opinion_events(body: str) -> list[dict[str, Any]]:
    return [data for name, data in _events(body) if name == "second_opinion"]


def _ask_twice(
    project_dir: str, first_sql: str, second_sql: str, extra: list[LLMResponse] | None = None
) -> tuple[TestClient, ScriptedLLM, str]:
    primary = ScriptedLLM(_answer(first_sql, "First."))
    second_model = ScriptedLLM(_answer(second_sql, "Second.") + (extra or []))
    client = TestClient(web_app.app)
    client.__enter__()
    client.post("/api/projects/load", json={"path": project_dir})
    web_app._state.llm_client = cast(Any, primary)
    web_app._state.second_opinion_client = cast(Any, second_model)
    web_app._state.second_opinion_model = "second-model"
    web_app._state.second_opinion_provider = "openai"
    client.post("/api/chat", json={"message": "How many orders?", "session_id": "s1"})
    body = client.post(
        "/api/chat",
        json={"message": "How many orders?", "session_id": "s1", "second_opinion": True},
    ).text
    return client, second_model, body


def test_second_opinion_with_same_result_says_so(
    isolated_web_state: None, project_dir: str
) -> None:
    client, _, body = _ask_twice(
        project_dir, "SELECT COUNT(*) AS n FROM orders", "SELECT COUNT(*) AS orders FROM orders"
    )
    client.__exit__(None, None, None)
    (comparison,) = _second_opinion_events(body)
    assert comparison["same_result"] is True
    assert comparison["second_sql"] == "SELECT COUNT(*) AS orders FROM orders"
    assert "note" not in comparison


def test_second_opinion_same_result_notes_a_unit_change(
    isolated_web_state: None, project_dir: str
) -> None:
    client, _, body = _ask_twice(
        project_dir,
        "SELECT COUNT(*) * 1000.0 AS mwh FROM orders",
        "SELECT COUNT(*) * 1.0 AS gwh FROM orders",
    )
    client.__exit__(None, None, None)
    (comparison,) = _second_opinion_events(body)
    assert comparison["same_result"] is True
    assert comparison["note"] == "mwh: scaled x0.001"


def test_second_opinion_differences_are_described_once(
    isolated_web_state: None, project_dir: str
) -> None:
    described = LLMResponse(
        content=[TextBlock(text="- The second query subtracts 1.")], stop_reason="end_turn"
    )
    client, second_model, body = _ask_twice(
        project_dir,
        "SELECT COUNT(*) AS n FROM orders",
        "SELECT COUNT(*) - 1 AS n FROM orders",
        extra=[described],
    )
    (comparison,) = _second_opinion_events(body)
    assert comparison["same_result"] is False
    request = {"session_id": "s1", "turn_id": comparison["turn_id"]}
    first = client.post("/api/second-opinion/differences", json=request).text
    again = client.post("/api/second-opinion/differences", json=request).text
    conversation = client.get("/api/conversations/s1").json()
    client.__exit__(None, None, None)

    assert _events(first) == [("differences", {"text": "- The second query subtracts 1."})]
    assert _events(again) == _events(first)  # saved, not asked again
    prompt = second_model.seen[-1][0]["content"]
    assert "SELECT COUNT(*) - 1 AS n FROM orders" in prompt and "1 rows x 1 columns" in prompt
    saved = next(e for e in conversation["events"] if e["event"] == "second_opinion")
    assert saved["data"]["differences"] == "- The second query subtracts 1."


def test_asking_twice_hides_every_earlier_answer(
    isolated_web_state: None, project_dir: str
) -> None:
    client, second_model, _ = _ask_twice(
        project_dir,
        "SELECT COUNT(*) AS n FROM orders",
        "SELECT COUNT(*) AS n FROM orders",
        extra=_answer("SELECT COUNT(*) AS m FROM orders", "Third."),
    )
    body = client.post(
        "/api/chat",
        json={"message": "How many orders?", "session_id": "s1", "second_opinion": True},
    ).text
    client.__exit__(None, None, None)
    third_call = _texts(second_model.seen[2])
    assert "First." not in third_call and "Second." not in third_call
    # Still compared with the first answer.
    (comparison,) = _second_opinion_events(body)
    assert comparison["first_sql"] == "SELECT COUNT(*) AS n FROM orders"


def test_saved_sql_that_writes_is_not_rerun(isolated_web_state: None, project_dir: str) -> None:
    client, _, body = _ask_twice(
        project_dir, "SELECT COUNT(*) AS n FROM orders", "SELECT COUNT(*) - 1 AS n FROM orders"
    )
    (comparison,) = _second_opinion_events(body)
    # As in an imported session: the saved event holds SQL no model wrote here.
    conversations = web_app._state.conversations
    assert conversations is not None
    saved = next(e for e in conversations.get("s1")["events"] if e["event"] == "second_opinion")
    saved["data"]["first_sql"] = "DELETE FROM orders"
    request = {"session_id": "s1", "turn_id": comparison["turn_id"]}
    answer = client.post("/api/second-opinion/differences", json=request).text
    client.__exit__(None, None, None)
    ((name, data),) = _events(answer)
    assert name == "error" and "not a read-only query" in data["error"]


def test_file_exploration_sets_up_the_second_opinion_model(
    isolated_web_state: None, test_duckdb_path: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(web_app, "create_llm_client", lambda **kwargs: ScriptedLLM([]))
    monkeypatch.setenv("SECOND_OPINION_LLM_PROVIDER", "ollama")
    monkeypatch.setenv("SECOND_OPINION_MODEL", "qwen3:8b")
    with TestClient(web_app.app) as client:
        explored = client.post("/api/explore", json={"paths": [str(test_duckdb_path)]}).json()
        settings = client.get("/api/settings/llm").json()
    assert explored["success"], explored
    assert settings["second_opinion"]["model"] == "qwen3:8b"


def _thinking_answer(sql: str, text: str, signature: str) -> list[LLMResponse]:
    """An answer whose tool call comes with a reasoning block, as Claude's do."""
    call, final = _answer(sql, text)
    thinking = ThinkingBlock(raw={"type": "thinking", "thinking": "", "signature": signature})
    call.content.insert(0, thinking)
    return [call, final]


def test_reasoning_stays_in_the_view_it_was_written_in(
    isolated_web_state: None, project_dir: str
) -> None:
    sql = "SELECT COUNT(*) AS n FROM orders"
    primary = ScriptedLLM(
        _thinking_answer(sql, "Zero.", "sig-zero")
        + _thinking_answer(sql, "First.", "sig-first")
        + _thinking_answer(sql, "Third.", "sig-third")
    )
    second_model = ScriptedLLM(_thinking_answer(sql, "Second.", "sig-second"))
    with TestClient(web_app.app) as client:
        client.post("/api/projects/load", json={"path": project_dir})
        web_app._state.llm_client = cast(Any, primary)
        web_app._state.second_opinion_client = cast(Any, second_model)
        web_app._state.second_opinion_model = "second-model"
        web_app._state.second_opinion_provider = "anthropic"
        for message, second_opinion in [
            ("How many plants?", False),
            ("How many orders?", False),
            ("How many orders?", True),
            ("And by state?", False),
        ]:
            body = {"message": message, "session_id": "s1", "second_opinion": second_opinion}
            client.post("/api/chat", json=body)

    # The second opinion sees no reasoning written in another view, but keeps
    # its own while its tool call is answered.
    assert "sig-zero" not in _texts(second_model.seen[0])
    assert "sig-first" not in _texts(second_model.seen[1])
    assert "sig-zero" not in _texts(second_model.seen[1])
    assert "sig-second" in _texts(second_model.seen[1])
    # Later turns replay the primary model's reasoning, and never the second opinion's.
    later = _texts(primary.seen[-1])
    assert "sig-zero" in later and "sig-first" in later and "sig-third" in later
    assert "Second." in later and "sig-second" not in later
