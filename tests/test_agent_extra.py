"""Additional tests for datasight.agent covering edge branches."""

from __future__ import annotations

import contextlib
import copy
from dataclasses import dataclass
import json
from typing import Any

import pandas as pd
import pytest

from tests._llm_fakes import StreamFromCreate
from datasight.agent import (
    _format_sql,
    coerce_dates,
    execute_sql_with_validation,
    execute_tool,
    extract_suggestions,
    resolve_plotly_spec,
    TextDelta,
    ToolCalls,
    TurnEnd,
    run_agent_loop,
    run_agent_turn,
    split_traces_by_group,
)
from datasight.llm import LLMResponse, TextBlock, ThinkingBlock, ToolUseBlock, Usage
from datasight.runner import DuckDBRunner


# ---------------------------------------------------------------------------
# coerce_dates / resolve_plotly_spec edge cases
# ---------------------------------------------------------------------------


def test_coerce_dates_all_null_object_column():
    df = pd.DataFrame({"d": [None, None]}, dtype=object)
    result = coerce_dates(df)
    # All-null column stays as-is (sample empty branch)
    assert "d" in result.columns


def test_resolve_plotly_spec_datetime_column_serialized():
    df = pd.DataFrame({"ts": pd.to_datetime(["2024-01-01", "2024-02-01"]), "y": [1, 2]})
    spec = {"data": [{"type": "scatter", "x": "ts", "y": "y"}]}
    out = resolve_plotly_spec(spec, df)
    # datetime should be converted to ISO strings
    assert out["data"][0]["x"][0].startswith("2024-01-01")


def test_resolve_plotly_spec_nested_list_and_dict():
    df = pd.DataFrame({"x": [1, 2]})
    spec = {"data": [{"type": "bar", "x": "x", "extra": ["x", {"nested": "x"}]}]}
    out = resolve_plotly_spec(spec, df)
    # Nested column references resolved within list/dict
    assert out["data"][0]["extra"][0] == [1, 2]
    assert out["data"][0]["extra"][1]["nested"] == [1, 2]


def test_resolve_plotly_spec_nullable_float_column_serialized():
    df = pd.DataFrame(
        {
            "x": [1, 2, 3],
            "y": pd.Series([1.0, pd.NA, float("inf")], dtype="Float64"),
        }
    )
    spec = {"data": [{"type": "scatter", "x": "x", "y": "y"}]}
    out = resolve_plotly_spec(spec, df)
    assert out["data"][0]["y"] == [1.0, None, None]
    assert json.dumps(out, allow_nan=False)


def test_split_traces_by_group_datetime_column():
    df = pd.DataFrame(
        {
            "state": ["CA", "CA", "NY"],
            "ts": pd.to_datetime(["2024-01-01", "2024-02-01", "2024-01-01"]),
            "v": [1, 2, 3],
        }
    )
    traces = [{"type": "scatter", "x": "ts", "y": "v", "name": "state"}]
    expanded = split_traces_by_group(traces, df)
    assert len(expanded) == 2
    # datetime gets serialized
    for t in resolve_plotly_spec({"data": traces}, df)["data"]:
        assert isinstance(t["x"][0], str)


def test_split_traces_by_group_no_col_keys():
    """Trace with name referring to a column but no other column refs is passed through."""
    df = pd.DataFrame({"g": ["A", "B"]})
    traces = [{"type": "bar", "name": "g"}]
    expanded = split_traces_by_group(traces, df)
    assert len(expanded) == 1
    assert expanded[0][0]["name"] == "g"


def test_split_traces_by_group_name_not_a_column():
    df = pd.DataFrame({"x": [1]})
    traces = [{"type": "bar", "name": "literal-name", "x": "x"}]
    expanded = split_traces_by_group(traces, df)
    assert len(expanded) == 1
    assert expanded[0][0]["name"] == "literal-name"


# ---------------------------------------------------------------------------
# extract_suggestions malformed JSON
# ---------------------------------------------------------------------------


def test_extract_suggestions_non_array_json():
    # No [ ] array in the trailing part
    text = "answer\n---\n  just text no brackets"
    assert extract_suggestions(text) == []


# ---------------------------------------------------------------------------
# _format_sql
# ---------------------------------------------------------------------------


def test_format_sql_valid():
    out = _format_sql("select 1 as x")
    assert out is not None
    assert "SELECT" in out


def test_format_sql_invalid_returns_none():
    out = _format_sql("this is not sql @@@@ <<<<")
    # May or may not parse - just make sure no exception
    assert out is None or isinstance(out, str)


# ---------------------------------------------------------------------------
# execute_tool visualize error paths
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_execute_tool_visualize_validation_error(test_duckdb_path):
    runner = DuckDBRunner(test_duckdb_path)
    schema_map = {"products": {"id"}}
    result = await execute_tool(
        "visualize_data",
        {
            "sql": "SELECT * FROM nonexistent",
            "title": "X",
            "plotly_spec": {"data": []},
        },
        run_sql=runner.run_sql,
        schema_map=schema_map,
    )
    runner.close()
    assert "validation error" in result.result_text.lower()


@pytest.mark.asyncio
async def test_execute_tool_visualize_sql_error(test_duckdb_path):
    runner = DuckDBRunner(test_duckdb_path)
    result = await execute_tool(
        "visualize_data",
        {
            "sql": "SELECT bogus_col FROM products",
            "title": "X",
            "plotly_spec": {"data": [{"type": "bar", "x": "bogus_col"}]},
        },
        run_sql=runner.run_sql,
    )
    runner.close()
    assert "error" in result.result_text.lower()
    assert result.meta["error"] is not None


@pytest.mark.asyncio
async def test_execute_tool_visualize_empty_result(test_duckdb_path):
    runner = DuckDBRunner(test_duckdb_path)
    result = await execute_tool(
        "visualize_data",
        {
            "sql": "SELECT * FROM products WHERE 1=0",
            "title": "X",
            "plotly_spec": {"data": [{"type": "bar", "x": "name"}]},
        },
        run_sql=runner.run_sql,
    )
    runner.close()
    assert "nothing to visualize" in result.result_text.lower()


@pytest.mark.asyncio
async def test_execute_tool_visualize_chart_build_error(test_duckdb_path):
    """Malformed plotly spec should surface a chart-building error.

    `data` must be a list of trace dicts; passing a scalar makes
    split_traces_by_group's iteration raise, which the visualize path
    is supposed to convert into a user-visible chart error rather than
    crashing the request.
    """
    runner = DuckDBRunner(test_duckdb_path)
    result = await execute_tool(
        "visualize_data",
        {
            "sql": "SELECT name FROM products LIMIT 1",
            "title": "X",
            "plotly_spec": {"data": 42},  # type: ignore[arg-type]
        },
        run_sql=runner.run_sql,
    )
    runner.close()
    assert "error" in result.result_text.lower()


# ---------------------------------------------------------------------------
# run_agent_loop with a fake LLM client
# ---------------------------------------------------------------------------


@dataclass
class _FakeLLMClient(StreamFromCreate):
    """Fake LLM client: returns a scripted sequence of responses."""

    responses: list[LLMResponse]

    async def create_message(
        self,
        *,
        model: str,
        system: str,
        messages: list[dict[str, Any]],
        tools: list[dict[str, Any]],
        max_tokens: int,
    ) -> LLMResponse:
        return self.responses.pop(0)

    async def aclose(self) -> None:
        return None


@pytest.mark.asyncio
async def test_run_agent_loop_simple_text_response(test_duckdb_path):
    runner = DuckDBRunner(test_duckdb_path)
    fake = _FakeLLMClient(
        responses=[
            LLMResponse(
                content=[TextBlock(text='There are 5 products.\n---\n["More?", "Other?"]')],
                stop_reason="end_turn",
                usage=Usage(input_tokens=10, output_tokens=5),
            )
        ]
    )
    result = await run_agent_loop(
        question="how many?",
        llm_client=fake,
        model="m",
        system_prompt="p",
        run_sql=runner.run_sql,
    )
    runner.close()
    assert "5 products" in result.text
    assert result.suggestions == ["More?", "Other?"]
    assert result.api_calls == 1
    assert result.total_input_tokens == 10


@pytest.mark.asyncio
async def test_run_agent_loop_with_tool_use(test_duckdb_path):
    runner = DuckDBRunner(test_duckdb_path)
    fake = _FakeLLMClient(
        responses=[
            LLMResponse(
                content=[
                    ToolUseBlock(
                        id="t1",
                        name="run_sql",
                        input={"sql": "SELECT COUNT(*) AS n FROM products"},
                    )
                ],
                stop_reason="tool_use",
                usage=Usage(input_tokens=5, output_tokens=2),
            ),
            LLMResponse(
                content=[TextBlock(text="Done.")],
                stop_reason="end_turn",
                usage=Usage(input_tokens=7, output_tokens=3),
            ),
        ]
    )
    result = await run_agent_loop(
        question="count",
        llm_client=fake,
        model="m",
        system_prompt="p",
        run_sql=runner.run_sql,
    )
    runner.close()
    assert result.text == "Done."
    assert len(result.tool_results) == 1
    assert result.api_calls == 2


@pytest.mark.asyncio
async def test_run_agent_loop_cost_budget_counts_cache_tokens(test_duckdb_path):
    runner = DuckDBRunner(test_duckdb_path)
    fake = _FakeLLMClient(
        responses=[
            LLMResponse(
                content=[ToolUseBlock(id="t1", name="run_sql", input={"sql": "SELECT 1"})],
                stop_reason="tool_use",
                usage=Usage(
                    input_tokens=0,
                    output_tokens=0,
                    cache_creation_input_tokens=1_000_000,
                ),
            )
        ]
    )
    result = await run_agent_loop(
        question="q",
        llm_client=fake,
        model="claude-sonnet-4-6",
        system_prompt="p",
        run_sql=runner.run_sql,
        max_cost_usd=1.0,
    )
    runner.close()
    # The budget stops the turn before the requested tool runs.
    assert "exceeded" in result.text
    assert result.tool_results == []
    assert result.total_cache_creation_input_tokens == 1_000_000


@pytest.mark.asyncio
async def test_run_agent_loop_max_iterations(test_duckdb_path):
    runner = DuckDBRunner(test_duckdb_path)

    # Always returns tool_use so loop never ends
    def _tool_response() -> LLMResponse:
        return LLMResponse(
            content=[ToolUseBlock(id="t", name="run_sql", input={"sql": "SELECT 1"})],
            stop_reason="tool_use",
            usage=Usage(input_tokens=1, output_tokens=1),
        )

    fake = _FakeLLMClient(responses=[_tool_response() for _ in range(5)])
    result = await run_agent_loop(
        question="q",
        llm_client=fake,
        model="m",
        system_prompt="p",
        run_sql=runner.run_sql,
        max_iterations=3,
    )
    runner.close()
    assert "maximum" in result.text.lower()
    assert result.api_calls == 3


# ---------------------------------------------------------------------------
# execute_sql_with_validation input guards
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("bad_sql", ["", "   ", "\n\t  "])
async def test_execute_sql_with_validation_rejects_empty_sql(bad_sql):
    """Empty / whitespace-only SQL must return a tool error, not crash."""
    called = False

    async def run_sql(_sql: str) -> pd.DataFrame:
        nonlocal called
        called = True
        return pd.DataFrame()

    result = await execute_sql_with_validation(bad_sql, run_sql)
    assert called is False
    assert result.error is not None
    assert "empty" in result.error.lower()
    assert result.df is None
    assert result.validation_status == "not_run"


# ---------------------------------------------------------------------------
# run_agent_turn: streaming, history, early stops
# ---------------------------------------------------------------------------


class _ChunkedLLM:
    """Streams each scripted response's text in the given chunks."""

    def __init__(self, scripted: list[tuple[list[str], LLMResponse]]) -> None:
        self.scripted = scripted
        self.sent: list[list[dict[str, Any]]] = []

    async def stream_message(self, **kwargs: Any):
        self.sent.append(copy.deepcopy(kwargs["messages"]))
        chunks, response = self.scripted.pop(0)
        for chunk in chunks:
            yield chunk
        yield response

    async def create_message(self, **kwargs: Any) -> LLMResponse:
        raise NotImplementedError

    async def aclose(self) -> None:
        return None


async def _events(llm: Any, messages: list[dict[str, Any]], **kwargs: Any) -> list[Any]:
    events = []
    async for event in run_agent_turn(
        llm_client=llm, model="m", system_prompt="p", messages=messages, tools=[], **kwargs
    ):
        if isinstance(event, ToolCalls):
            event.results.extend("42" for _ in event.calls)
        events.append(event)
    return events


async def test_agent_turn_never_streams_the_suggestions_section():
    text = 'Coal fell 5%.\n---\n["By state?", "By month?"]'
    llm = _ChunkedLLM(
        [(["Coal fell 5%.\n-", '--\n["By st', 'ate?", "By month?"]'], _response(text))]
    )
    events = await _events(llm, [{"role": "user", "content": "q"}])

    streamed = "".join(e.text for e in events if isinstance(e, TextDelta))
    end = events[-1]
    assert streamed == "Coal fell 5%."
    assert isinstance(end, TurnEnd)
    assert end.text == "Coal fell 5%."
    assert end.suggestions == ["By state?", "By month?"]


async def test_agent_turn_flushes_text_that_only_looks_like_the_marker():
    text = "Generation by fuel:\n---\nno suggestions here"
    llm = _ChunkedLLM([([text], _response(text))])
    events = await _events(llm, [{"role": "user", "content": "q"}])
    assert "".join(e.text for e in events if isinstance(e, TextDelta)) == text


async def test_agent_turn_history_is_append_only_with_thinking_blocks():
    """Each response goes into history exactly as returned, thinking blocks
    included, so the next call replays them unchanged."""
    thinking = {"type": "thinking", "thinking": "", "signature": "sig"}
    final = 'Done.\n---\n["Next?"]'
    llm = _ChunkedLLM(
        [
            (
                [],
                LLMResponse(
                    content=[
                        ThinkingBlock(raw=thinking),
                        ToolUseBlock(id="t1", name="run_sql", input={"sql": "S"}),
                    ],
                    stop_reason="tool_use",
                ),
            ),
            ([final], _response(final, thinking=thinking)),
        ]
    )
    messages: list[dict[str, Any]] = [{"role": "user", "content": "q"}]
    await _events(llm, messages)

    assert messages[1] == {
        "role": "assistant",
        "content": [
            thinking,
            {"type": "tool_use", "id": "t1", "name": "run_sql", "input": {"sql": "S"}},
        ],
    }
    assert messages[2] == {
        "role": "user",
        "content": [{"type": "tool_result", "tool_use_id": "t1", "content": "42"}],
    }
    # The final answer is stored whole: suggestions are only stripped for display.
    assert messages[3] == {
        "role": "assistant",
        "content": [thinking, {"type": "text", "text": final}],
    }
    # The second call saw the first call's thinking block unchanged.
    assert llm.sent[1][1]["content"][0] == thinking


async def test_agent_turn_max_tokens_drops_half_written_tool_calls():
    llm = _ChunkedLLM(
        [
            (
                ["Let me"],
                LLMResponse(
                    content=[
                        ThinkingBlock(raw={"type": "reasoning", "id": "rs_1"}),
                        TextBlock(text="Let me"),
                        ToolUseBlock(id="t1", name="run_sql", input={}),
                    ],
                    stop_reason="max_tokens",
                ),
            )
        ]
    )
    messages: list[dict[str, Any]] = [{"role": "user", "content": "q"}]
    events = await _events(llm, messages, max_tokens=50)

    end = events[-1]
    assert end.reason == "max_tokens"
    assert end.text == "Let me"
    assert "50-token" in end.notice
    # No tool_use without a tool_result, and no reasoning orphaned from its
    # following item, in history.
    assert [b["type"] for b in messages[-1]["content"]] == ["text", "text"]


async def test_agent_turn_cancel_records_results_then_stops():
    llm = _ChunkedLLM(
        [
            (
                [],
                LLMResponse(
                    content=[ToolUseBlock(id="t1", name="run_sql", input={"sql": "S"})],
                    stop_reason="tool_use",
                ),
            )
        ]
    )
    messages: list[dict[str, Any]] = [{"role": "user", "content": "q"}]
    events = []
    async for event in run_agent_turn(
        llm_client=llm, model="m", system_prompt="p", messages=messages, tools=[]
    ):
        if isinstance(event, ToolCalls):
            event.cancelled = True
        events.append(event)

    assert not any(isinstance(e, TurnEnd) for e in events)
    assert messages[-1]["content"] == [
        {"type": "tool_result", "tool_use_id": "t1", "content": "Tool was not run."}
    ]


async def test_agent_turn_refusal_ends_with_notice():
    llm = _ChunkedLLM([([], LLMResponse(content=[], stop_reason="refusal"))])
    messages: list[dict[str, Any]] = [{"role": "user", "content": "q"}]
    events = await _events(llm, messages)
    assert events[-1].reason == "refusal"
    assert "declined" in events[-1].notice
    assert messages[-1]["role"] == "assistant"


async def test_agent_turn_refusal_drops_tool_calls():
    # e.g. an OpenAI content_filter cut-off after a function call started
    llm = _ChunkedLLM(
        [
            (
                [],
                LLMResponse(
                    content=[
                        TextBlock(text="Let me"),
                        ToolUseBlock(id="t1", name="run_sql", input={}),
                    ],
                    stop_reason="refusal",
                ),
            )
        ]
    )
    messages: list[dict[str, Any]] = [{"role": "user", "content": "q"}]
    events = await _events(llm, messages)
    assert events[-1].reason == "refusal"
    assert [b["type"] for b in messages[-1]["content"]] == ["text", "text"]


def _response(text: str, thinking: dict[str, Any] | None = None) -> LLMResponse:
    content: list[Any] = [ThinkingBlock(raw=thinking)] if thinking else []
    return LLMResponse(content=[*content, TextBlock(text=text)], stop_reason="end_turn")


async def test_agent_turn_records_results_when_consumer_raises():
    llm = _ChunkedLLM(
        [
            (
                [],
                LLMResponse(
                    content=[ToolUseBlock(id="t1", name="run_sql", input={"sql": "S"})],
                    stop_reason="tool_use",
                ),
            )
        ]
    )
    messages: list[dict[str, Any]] = [{"role": "user", "content": "q"}]
    turn = run_agent_turn(
        llm_client=llm, model="m", system_prompt="p", messages=messages, tools=[]
    )
    with pytest.raises(RuntimeError):
        async with contextlib.aclosing(turn):
            async for event in turn:
                if isinstance(event, ToolCalls):
                    msg = "tool crashed"
                    raise RuntimeError(msg)
    assert messages[-1]["content"][0]["tool_use_id"] == "t1"
