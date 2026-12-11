"""Tests for LLM client implementations.

Client tests drive the real provider SDKs against canned HTTP responses
(``httpx2.MockTransport``), so they also check the request and streaming
event shapes each SDK speaks.
"""

from __future__ import annotations

import json
from collections.abc import AsyncIterator
from typing import Any

import httpx2
import pytest

from datasight.exceptions import ConfigurationError, LLMConnectionError, LLMResponseError
from datasight.llm import (
    AnthropicLLMClient,
    LLMResponse,
    OllamaLLMClient,
    OpenAILLMClient,
    TextBlock,
    ThinkingBlock,
    ToolUseBlock,
    Usage,
    _augment_if_context_overflow,
    _convert_messages_to_openai,
    _convert_messages_to_responses,
    _convert_tools_to_openai,
    _is_context_overflow_error,
    create_llm_client,
    drop_blocks,
    serialize_content,
)

# ---------------------------------------------------------------------------
# serialize_content
# ---------------------------------------------------------------------------


def test_serialize_content_text_only():
    result = serialize_content([TextBlock(text="hello")])
    assert result == [{"type": "text", "text": "hello"}]


def test_serialize_content_tool_use():
    result = serialize_content(
        [
            TextBlock(text="ok"),
            ToolUseBlock(id="t1", name="run_sql", input={"sql": "SELECT 1"}),
        ]
    )
    assert result == [
        {"type": "text", "text": "ok"},
        {
            "type": "tool_use",
            "id": "t1",
            "name": "run_sql",
            "input": {"sql": "SELECT 1"},
        },
    ]


def test_serialize_content_empty():
    assert serialize_content([]) == []


# ---------------------------------------------------------------------------
# Context-overflow detection
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "message",
    [
        "This model's maximum context length is 8192 tokens.",
        "error code: context_length_exceeded",
        "prompt is too long: 250000 tokens > 200000 maximum",
        "Request failed: too many tokens in the request",
        "exceeded tokens budget for this tier",
        "Input token limit exceeded",
        "Request too large for this model",
        "Anthropic API error: input is too long for model",
        "400 Bad Request: maximum context exceeded",
        # Observed OpenAI-compatible 413 response — error code + phrase.
        (
            "Error code: 413 - {'error': {'code': 'tokens_limit_reached', "
            "'message': 'Request body too large for gpt-4o model. Max size: 8000 tokens.'}}"
        ),
    ],
)
def test_is_context_overflow_error_matches(message: str):
    assert _is_context_overflow_error(message) is True


@pytest.mark.parametrize(
    "message",
    [
        "",
        "rate limit exceeded",
        "authentication failed",
        "internal server error",
        "connection timed out",
        "model not found",
    ],
)
def test_is_context_overflow_error_non_matches(message: str):
    assert _is_context_overflow_error(message) is False


def test_augment_if_context_overflow_appends_hint_when_match():
    augmented = _augment_if_context_overflow("prompt is too long: 300000 tokens")
    assert "SCHEMA_INCLUDE_MAX_BYTES=0" in augmented
    assert "context-window overflow" in augmented
    assert augmented.startswith("prompt is too long")


def test_augment_if_context_overflow_passthrough_when_no_match():
    msg = "authentication failed — check your API key"
    assert _augment_if_context_overflow(msg) == msg


# ---------------------------------------------------------------------------
# Conversion helpers
# ---------------------------------------------------------------------------


def test_convert_tools_to_openai():
    tools = [
        {
            "name": "run_sql",
            "description": "Run a query",
            "input_schema": {"type": "object", "properties": {"sql": {"type": "string"}}},
        },
        {"name": "no_desc"},
    ]
    result = _convert_tools_to_openai(tools)
    assert result[0]["type"] == "function"
    assert result[0]["function"]["name"] == "run_sql"
    assert result[0]["function"]["description"] == "Run a query"
    assert result[0]["function"]["parameters"]["type"] == "object"
    assert result[1]["function"]["description"] == ""
    assert result[1]["function"]["parameters"] == {}


def test_convert_messages_to_openai_user_string():
    result = _convert_messages_to_openai("sys", [{"role": "user", "content": "hello"}])
    assert result[0] == {"role": "system", "content": "sys"}
    assert result[1] == {"role": "user", "content": "hello"}


def test_convert_messages_to_openai_tool_result():
    msgs = [
        {
            "role": "user",
            "content": [
                {
                    "type": "tool_result",
                    "tool_use_id": "t1",
                    "content": "42",
                }
            ],
        }
    ]
    result = _convert_messages_to_openai("sys", msgs)
    assert result[-1] == {"role": "tool", "tool_call_id": "t1", "content": "42"}


def test_convert_messages_to_openai_assistant_string():
    result = _convert_messages_to_openai("sys", [{"role": "assistant", "content": "hi there"}])
    assert result[-1] == {"role": "assistant", "content": "hi there"}


def test_convert_messages_to_openai_assistant_with_tool_use():
    msgs = [
        {
            "role": "assistant",
            "content": [
                {"type": "text", "text": "let me query"},
                {
                    "type": "tool_use",
                    "id": "t1",
                    "name": "run_sql",
                    "input": {"sql": "SELECT 1"},
                },
            ],
        }
    ]
    result = _convert_messages_to_openai("sys", msgs)
    asst = result[-1]
    assert asst["role"] == "assistant"
    assert asst["content"] == "let me query"
    assert asst["tool_calls"][0]["id"] == "t1"
    assert asst["tool_calls"][0]["function"]["name"] == "run_sql"
    assert json.loads(asst["tool_calls"][0]["function"]["arguments"]) == {"sql": "SELECT 1"}


def test_convert_messages_to_openai_assistant_tool_only_no_text():
    msgs = [
        {
            "role": "assistant",
            "content": [
                {
                    "type": "tool_use",
                    "id": "t1",
                    "name": "run_sql",
                    "input": {"sql": "SELECT 1"},
                }
            ],
        }
    ]
    result = _convert_messages_to_openai("sys", msgs)
    asst = result[-1]
    assert asst["content"] is None
    assert "tool_calls" in asst


def test_serialize_content_thinking_round_trips_raw_block():
    raw = {"type": "thinking", "thinking": "", "signature": "sig"}
    assert serialize_content([ThinkingBlock(raw=raw)]) == [raw]


def test_drop_blocks_removes_only_named_types():
    kept = {"role": "user", "content": "q"}
    msgs = [
        kept,
        {
            "role": "assistant",
            "content": [
                {"type": "thinking", "thinking": "", "signature": "s"},
                {"type": "text", "text": "a"},
            ],
        },
    ]
    out = drop_blocks(msgs, frozenset({"thinking"}))
    assert out[0] is kept
    assert out[1]["content"] == [{"type": "text", "text": "a"}]
    # The input history is not modified.
    assert len(msgs[1]["content"]) == 2


def test_convert_messages_to_openai_skips_reasoning_blocks():
    msgs = [
        {
            "role": "assistant",
            "content": [
                {"type": "thinking", "thinking": "", "signature": "s"},
                {"type": "reasoning", "id": "rs_1", "summary": []},
                {"type": "text", "text": "a"},
            ],
        }
    ]
    assert _convert_messages_to_openai("sys", msgs)[-1] == {"role": "assistant", "content": "a"}


def test_convert_messages_to_responses():
    reasoning = {"type": "reasoning", "id": "rs_1", "summary": [], "encrypted_content": "e"}
    msgs = [
        {"role": "user", "content": "how much coal?"},
        {
            "role": "assistant",
            "content": [
                reasoning,
                {"type": "thinking", "thinking": "", "signature": "s"},
                {"type": "text", "text": "checking"},
                {"type": "tool_use", "id": "call_1", "name": "run_sql", "input": {"sql": "S"}},
            ],
        },
        {
            "role": "user",
            "content": [{"type": "tool_result", "tool_use_id": "call_1", "content": "42"}],
        },
    ]
    assert _convert_messages_to_responses(msgs) == [
        {"role": "user", "content": "how much coal?"},
        reasoning,
        {"role": "assistant", "content": "checking"},
        {
            "type": "function_call",
            "call_id": "call_1",
            "name": "run_sql",
            "arguments": '{"sql": "S"}',
        },
        {"type": "function_call_output", "call_id": "call_1", "output": "42"},
    ]


# ---------------------------------------------------------------------------
# Mock HTTP helpers
# ---------------------------------------------------------------------------


def _sse(events: list[tuple[str | None, Any]]) -> bytes:
    """Encode (event name, data) pairs as a server-sent-event stream."""
    out: list[str] = []
    for name, data in events:
        if name:
            out.append(f"event: {name}")
        out.append("data: " + (data if isinstance(data, str) else json.dumps(data)))
        out.append("")
    return ("\n".join(out) + "\n").encode()


class _Server:
    """Replies to each request with the next queued body or response."""

    def __init__(self, *replies: bytes | httpx2.Response | Exception) -> None:
        self.replies = list(replies)
        self.requests: list[httpx2.Request] = []

    def __call__(self, request: httpx2.Request) -> httpx2.Response:
        self.requests.append(request)
        reply = self.replies.pop(0)
        if isinstance(reply, Exception):
            raise reply
        if isinstance(reply, httpx2.Response):
            return reply
        return httpx2.Response(200, content=reply, headers={"content-type": "text/event-stream"})

    def body(self, index: int = -1) -> dict[str, Any]:
        return json.loads(self.requests[index].content)


def _attach(client: Any, server: _Server) -> Any:
    """Point a datasight client's SDK at ``server``, keeping its other settings."""
    client._client = client._client.copy(
        http_client=httpx2.AsyncClient(transport=httpx2.MockTransport(server))
    )
    return client


def _error(status: int, message: str) -> httpx2.Response:
    # retry-after-ms keeps SDK retries in tests fast.
    return httpx2.Response(
        status,
        json={"type": "error", "error": {"type": "api_error", "message": message}},
        headers={"retry-after-ms": "1"},
    )


async def _collect(client: Any, **kwargs: Any) -> tuple[list[str], LLMResponse]:
    """Return the streamed text deltas and the final response."""
    defaults: dict[str, Any] = {
        "model": "m",
        "system": "sys",
        "messages": [{"role": "user", "content": "q"}],
        "tools": [],
        "max_tokens": 100,
    }
    deltas: list[str] = []
    response = None
    async for item in client.stream_message(**{**defaults, **kwargs}):
        if isinstance(item, LLMResponse):
            response = item
        else:
            deltas.append(item)
    assert response is not None
    return deltas, response


# ---------------------------------------------------------------------------
# AnthropicLLMClient
# ---------------------------------------------------------------------------


def _anthropic_stream(blocks: list[dict[str, Any]], stop_reason: str = "end_turn") -> bytes:
    events: list[tuple[str | None, Any]] = [
        (
            "message_start",
            {
                "type": "message_start",
                "message": {
                    "id": "msg_1",
                    "type": "message",
                    "role": "assistant",
                    "model": "claude-haiku-5-5",
                    "content": [],
                    "stop_reason": None,
                    "stop_sequence": None,
                    "usage": {
                        "input_tokens": 10,
                        "output_tokens": 1,
                        "cache_creation_input_tokens": 5,
                        "cache_read_input_tokens": 3,
                    },
                },
            },
        )
    ]
    for index, block in enumerate(blocks):
        if block["type"] == "text":
            start: dict[str, Any] = {"type": "text", "text": ""}
            deltas = [{"type": "text_delta", "text": part} for part in block["parts"]]
        elif block["type"] == "tool_use":
            start = {"type": "tool_use", "id": block["id"], "name": block["name"], "input": {}}
            deltas = [{"type": "input_json_delta", "partial_json": json.dumps(block["input"])}]
        else:
            start = {"type": "thinking", "thinking": "", "signature": ""}
            deltas = [{"type": "signature_delta", "signature": block["signature"]}]
        events.append(
            (
                "content_block_start",
                {"type": "content_block_start", "index": index, "content_block": start},
            )
        )
        for delta in deltas:
            events.append(
                (
                    "content_block_delta",
                    {"type": "content_block_delta", "index": index, "delta": delta},
                )
            )
        events.append(("content_block_stop", {"type": "content_block_stop", "index": index}))
    events.append(
        (
            "message_delta",
            {
                "type": "message_delta",
                "delta": {"stop_reason": stop_reason, "stop_sequence": None},
                "usage": {"output_tokens": 20},
            },
        )
    )
    events.append(("message_stop", {"type": "message_stop"}))
    return _sse(events)


async def test_anthropic_streams_text_and_maps_usage():
    server = _Server(_anthropic_stream([{"type": "text", "parts": ["hello ", "world"]}]))
    client = _attach(AnthropicLLMClient(api_key="sk-test"), server)

    deltas, response = await _collect(client)

    assert deltas == ["hello ", "world"]
    assert response.content == [TextBlock(text="hello world")]
    assert response.stop_reason == "end_turn"
    assert response.usage.input_tokens == 10
    assert response.usage.output_tokens == 20
    assert response.usage.cache_creation_input_tokens == 5
    assert response.usage.cache_read_input_tokens == 3


async def test_anthropic_request_caches_and_sends_no_temperature():
    """Current Claude models reject temperature. The last tool, the system
    prompt and the conversation (top-level cache_control) are cached; tool
    ORDER is load-bearing for cache hits, and the caller's tools are not
    mutated."""
    server = _Server(_anthropic_stream([{"type": "text", "parts": ["ok"]}]))
    client = _attach(AnthropicLLMClient(api_key="sk-test"), server)
    tools = [
        {"name": "run_sql", "description": "run", "input_schema": {"type": "object"}},
        {"name": "make_chart", "description": "chart", "input_schema": {"type": "object"}},
    ]
    messages = [
        {"role": "user", "content": "q"},
        {
            "role": "assistant",
            "content": [
                {"type": "reasoning", "id": "rs_1", "summary": []},
                {"type": "text", "text": "a"},
            ],
        },
        {"role": "user", "content": "q2"},
    ]

    await _collect(client, tools=tools, messages=messages)

    body = server.body()
    assert "temperature" not in body
    assert body["stream"] is True
    assert body["cache_control"] == {"type": "ephemeral"}
    assert body["system"][0]["cache_control"] == {"type": "ephemeral"}
    assert body["tools"][-1]["cache_control"] == {"type": "ephemeral"}
    assert "cache_control" not in body["tools"][0]
    assert "cache_control" not in tools[-1]
    # Another provider's reasoning items are not sent to Anthropic.
    assert body["messages"][1]["content"] == [{"type": "text", "text": "a"}]


async def test_anthropic_tool_use_keeps_thinking_block():
    server = _Server(
        _anthropic_stream(
            [
                {"type": "thinking", "signature": "sig-1"},
                {"type": "text", "parts": ["running"]},
                {"type": "tool_use", "id": "t1", "name": "run_sql", "input": {"sql": "SELECT 1"}},
            ],
            stop_reason="tool_use",
        )
    )
    client = _attach(AnthropicLLMClient(api_key="sk-test"), server)

    _, response = await _collect(client)

    assert response.stop_reason == "tool_use"
    thinking, text, tool = response.content
    assert isinstance(thinking, ThinkingBlock)
    assert thinking.raw == {"type": "thinking", "thinking": "", "signature": "sig-1"}
    assert text == TextBlock(text="running")
    assert tool == ToolUseBlock(id="t1", name="run_sql", input={"sql": "SELECT 1"})
    # The thinking block goes back into history unchanged and first.
    assert serialize_content(response.content)[0] == thinking.raw


@pytest.mark.parametrize("stop_reason", ["max_tokens", "refusal"])
async def test_anthropic_stop_reasons(stop_reason: str):
    server = _Server(_anthropic_stream([{"type": "text", "parts": ["x"]}], stop_reason))
    client = _attach(AnthropicLLMClient(api_key="sk-test"), server)
    _, response = await _collect(client)
    assert response.stop_reason == stop_reason


async def test_anthropic_create_message_returns_final_response():
    server = _Server(_anthropic_stream([{"type": "text", "parts": ["a", "b"]}]))
    client = _attach(AnthropicLLMClient(api_key="sk-test"), server)
    response = await client.create_message(
        model="m", system="s", messages=[{"role": "user", "content": "q"}], tools=[], max_tokens=9
    )
    assert response.content == [TextBlock(text="ab")]


async def test_anthropic_sdk_retries_server_errors():
    server = _Server(
        _error(529, "overloaded"), _anthropic_stream([{"type": "text", "parts": ["ok"]}])
    )
    client = _attach(AnthropicLLMClient(api_key="sk-test"), server)
    _, response = await _collect(client)
    assert response.content == [TextBlock(text="ok")]
    assert len(server.requests) == 2


async def test_anthropic_auth_error_is_configuration_error():
    server = _Server(_error(401, "invalid x-api-key"))
    client = _attach(AnthropicLLMClient(api_key="sk-test"), server)
    with pytest.raises(ConfigurationError, match="ANTHROPIC_API_KEY"):
        await _collect(client)
    assert len(server.requests) == 1


async def test_anthropic_context_overflow_error_adds_hint():
    server = _Server(_error(400, "prompt is too long: 250000 tokens > 200000 maximum"))
    client = _attach(AnthropicLLMClient(api_key="sk-test"), server)
    with pytest.raises(LLMResponseError) as excinfo:
        await _collect(client)
    assert "SCHEMA_INCLUDE_MAX_BYTES=0" in str(excinfo.value)
    assert "context-window overflow" in str(excinfo.value)


# ---------------------------------------------------------------------------
# OllamaLLMClient (Chat Completions)
# ---------------------------------------------------------------------------


def _chat_stream(deltas: list[tuple[dict[str, Any], str | None]]) -> bytes:
    def chunk(choices: list[dict[str, Any]], **extra: Any) -> dict[str, Any]:
        return {
            "id": "c1",
            "object": "chat.completion.chunk",
            "created": 0,
            "model": "m",
            "choices": choices,
            **extra,
        }

    events: list[tuple[str | None, Any]] = [
        (None, chunk([{"index": 0, "delta": delta, "finish_reason": finish}]))
        for delta, finish in deltas
    ]
    events.append(
        (None, chunk([], usage={"prompt_tokens": 7, "completion_tokens": 13, "total_tokens": 20}))
    )
    events.append((None, "[DONE]"))
    return _sse(events)


def _tool_call_delta(index: int, *, id: str = "", name: str = "", arguments: str = ""):
    call: dict[str, Any] = {"index": index, "function": {"arguments": arguments}}
    if id:
        call |= {"id": id, "type": "function"}
        call["function"]["name"] = name
    return {"tool_calls": [call]}


async def test_ollama_streams_text_and_maps_usage():
    server = _Server(
        _chat_stream([({"content": "ollama "}, None), ({"content": "says hi"}, "stop")])
    )
    client = _attach(OllamaLLMClient(), server)

    deltas, response = await _collect(client)

    assert deltas == ["ollama ", "says hi"]
    assert response.content == [TextBlock(text="ollama says hi")]
    assert response.stop_reason == "end_turn"
    assert response.usage.input_tokens == 7
    assert response.usage.output_tokens == 13
    body = server.body()
    assert body["temperature"] == 0
    assert body["stream_options"] == {"include_usage": True}
    assert "tools" not in body


async def test_chat_completions_assembles_tool_call_fragments():
    server = _Server(
        _chat_stream(
            [
                (_tool_call_delta(0, id="c1", name="run_sql"), None),
                (_tool_call_delta(0, arguments='{"sql": '), None),
                (_tool_call_delta(0, arguments='"SELECT 1"}'), None),
                (
                    _tool_call_delta(1, id="c2", name="run_sql", arguments="not-json{"),
                    "tool_calls",
                ),
            ]
        )
    )
    client = _attach(OllamaLLMClient(), server)

    _, response = await _collect(client, tools=[{"name": "run_sql"}])

    assert response.stop_reason == "tool_use"
    assert response.content == [
        ToolUseBlock(id="c1", name="run_sql", input={"sql": "SELECT 1"}),
        # Unparseable arguments fall back to empty input.
        ToolUseBlock(id="c2", name="run_sql", input={}),
    ]


async def test_chat_completions_length_with_tool_calls_prefers_max_tokens():
    """A truncated tool call has half its arguments: report max_tokens."""
    server = _Server(_chat_stream([(_tool_call_delta(0, id="c1", name="run_sql"), "length")]))
    client = _attach(OllamaLLMClient(), server)
    _, response = await _collect(client)
    assert response.stop_reason == "max_tokens"


@pytest.fixture
def no_retry_delay(monkeypatch):
    monkeypatch.setattr("datasight.llm.DEFAULT_RETRY_DELAY", 0)


async def test_ollama_retries_busy_server(no_retry_delay):
    server = _Server(_error(503, "server busy"), _chat_stream([({"content": "hi"}, "stop")]))
    client = _attach(OllamaLLMClient(), server)
    deltas, response = await _collect(client)
    assert deltas == ["hi"]
    assert response.stop_reason == "end_turn"
    assert len(server.requests) == 2


async def test_ollama_does_not_retry_client_errors(no_retry_delay):
    server = _Server(_error(404, "model not found"))
    client = _attach(OllamaLLMClient(), server)
    with pytest.raises(LLMResponseError, match="Ollama API error"):
        await _collect(client)
    assert len(server.requests) == 1


async def test_anthropic_retries_overloaded_error_mid_stream(no_retry_delay):
    overloaded = _sse(
        [("error", {"type": "error", "error": {"type": "overloaded_error", "message": "x"}})]
    )
    server = _Server(overloaded, _anthropic_stream([{"type": "text", "parts": ["ok"]}]))
    client = _attach(AnthropicLLMClient(api_key="sk-test"), server)
    deltas, response = await _collect(client)
    assert deltas == ["ok"]
    assert len(server.requests) == 2


class _BrokenBody(httpx2.AsyncByteStream):
    """A response body that sends ``head`` and then raises ``error``."""

    def __init__(self, head: bytes, error: Exception) -> None:
        self.head = head
        self.error = error

    async def __aiter__(self) -> AsyncIterator[bytes]:
        yield self.head
        raise self.error


# httpx2 lets some errors of the libraries under it through unwrapped.
@pytest.mark.parametrize(
    "error", [httpx2.ReadError("connection reset"), ConnectionResetError("connection reset")]
)
async def test_anthropic_retries_connection_dropped_mid_stream(no_retry_delay, error):
    body = _anthropic_stream([{"type": "text", "parts": ["ok"]}])
    head = body[: body.index(b"event: content_block_start")]
    dropped = httpx2.Response(
        200, stream=_BrokenBody(head, error), headers={"content-type": "text/event-stream"}
    )
    server = _Server(dropped, body)
    client = _attach(AnthropicLLMClient(api_key="sk-test"), server)
    deltas, _ = await _collect(client)
    assert deltas == ["ok"]
    assert len(server.requests) == 2


async def test_anthropic_failed_connect_is_left_to_sdk_retries(no_retry_delay):
    server = _Server(httpx2.ConnectError("refused"))
    client = _attach(AnthropicLLMClient(api_key="sk-test"), server)
    client._client = client._client.copy(max_retries=0)
    with pytest.raises(LLMConnectionError, match="Failed to connect"):
        await _collect(client)
    assert len(server.requests) == 1


async def test_anthropic_does_not_retry_after_text_was_streamed(no_retry_delay):
    body = _anthropic_stream([{"type": "text", "parts": ["partial"]}])
    # Cut the stream after the first text delta, then send an overloaded error.
    head = body[: body.index(b"content_block_stop") - len(b"event: ")]
    error = _sse(
        [("error", {"type": "error", "error": {"type": "overloaded_error", "message": "x"}})]
    )
    server = _Server(head + error)
    client = _attach(AnthropicLLMClient(api_key="sk-test"), server)
    with pytest.raises(LLMResponseError, match="overloaded"):
        await _collect(client)
    assert len(server.requests) == 1


async def test_ollama_stream_without_finish_reason_is_an_error():
    server = _Server(_chat_stream([({"content": "partial"}, None)]))
    client = _attach(OllamaLLMClient(), server)
    with pytest.raises(LLMResponseError, match="ended before"):
        await _collect(client)


async def test_ollama_context_overflow_error_adds_hint():
    server = _Server(_error(400, "maximum context length is 32768 tokens"))
    client = _attach(OllamaLLMClient(), server)
    with pytest.raises(LLMResponseError) as excinfo:
        await _collect(client)
    assert "context-window overflow" in str(excinfo.value)


# ---------------------------------------------------------------------------
# OpenAILLMClient (Responses API)
# ---------------------------------------------------------------------------


def _responses_stream(
    output: list[dict[str, Any]],
    *,
    deltas: tuple[str, ...] = (),
    delta_type: str = "response.output_text.delta",
    incomplete_reason: str | None = None,
) -> bytes:
    events: list[tuple[str | None, Any]] = [
        (
            delta_type,
            {
                "type": delta_type,
                "item_id": "msg_1",
                "output_index": 0,
                "content_index": 0,
                "delta": delta,
                "logprobs": [],
                "sequence_number": i,
            },
        )
        for i, delta in enumerate(deltas)
    ]
    status = "incomplete" if incomplete_reason else "completed"
    events.append(
        (
            f"response.{status}",
            {
                "type": f"response.{status}",
                "sequence_number": 99,
                "response": {
                    "id": "resp_1",
                    "object": "response",
                    "created_at": 0,
                    "model": "gpt-6-luna",
                    "status": status,
                    "incomplete_details": (
                        {"reason": incomplete_reason} if incomplete_reason else None
                    ),
                    "error": None,
                    "instructions": None,
                    "metadata": {},
                    "parallel_tool_calls": True,
                    "temperature": None,
                    "tool_choice": "auto",
                    "tools": [],
                    "top_p": None,
                    "output": output,
                    "usage": {
                        "input_tokens": 100,
                        "input_tokens_details": {"cached_tokens": 40},
                        "output_tokens": 20,
                        "output_tokens_details": {"reasoning_tokens": 5},
                        "total_tokens": 120,
                    },
                },
            },
        )
    )
    return _sse(events)


_REASONING_ITEM = {"type": "reasoning", "id": "rs_1", "summary": [], "encrypted_content": "enc"}


async def test_openai_responses_streams_text_reasoning_and_tool_calls():
    server = _Server(
        _responses_stream(
            [
                _REASONING_ITEM,
                {
                    "type": "message",
                    "id": "msg_1",
                    "role": "assistant",
                    "status": "completed",
                    "content": [{"type": "output_text", "text": "checking", "annotations": []}],
                },
                {
                    "type": "function_call",
                    "id": "fc_1",
                    "call_id": "call_1",
                    "name": "run_sql",
                    "arguments": '{"sql": "SELECT 1"}',
                    "status": "completed",
                },
            ],
            deltas=("check", "ing"),
        )
    )
    client = _attach(OpenAILLMClient(api_key="sk-test"), server)
    tools = [
        {
            "name": "run_sql",
            "description": "d",
            "input_schema": {"type": "object"},
            "strict": True,
        },
        {"name": "chart", "description": "d", "input_schema": {"type": "object"}},
    ]

    deltas, response = await _collect(client, tools=tools, max_tokens=500)

    assert deltas == ["check", "ing"]
    assert response.stop_reason == "tool_use"
    assert response.content == [
        ThinkingBlock(raw=_REASONING_ITEM),
        TextBlock(text="checking"),
        ToolUseBlock(id="call_1", name="run_sql", input={"sql": "SELECT 1"}),
    ]
    # OpenAI counts cached tokens inside input_tokens; Usage keeps them apart.
    assert response.usage.input_tokens == 60
    assert response.usage.cache_read_input_tokens == 40
    assert response.usage.output_tokens == 20

    body = server.body()
    assert server.requests[0].url.path.endswith("/responses")
    assert body["instructions"] == "sys"
    assert body["store"] is False
    assert body["include"] == ["reasoning.encrypted_content"]
    assert body["max_output_tokens"] == 500
    assert "temperature" not in body
    assert [t["strict"] for t in body["tools"]] == [True, False]


async def test_openai_responses_incomplete_is_max_tokens():
    server = _Server(_responses_stream([], incomplete_reason="max_output_tokens"))
    client = _attach(OpenAILLMClient(api_key="sk-test"), server)
    _, response = await _collect(client)
    assert response.stop_reason == "max_tokens"


async def test_openai_responses_content_filter_is_refusal():
    server = _Server(_responses_stream([], incomplete_reason="content_filter"))
    client = _attach(OpenAILLMClient(api_key="sk-test"), server)
    _, response = await _collect(client)
    assert response.stop_reason == "refusal"


async def test_openai_refusal_text_is_streamed():
    refusal = {
        "type": "message",
        "id": "msg_1",
        "role": "assistant",
        "status": "completed",
        "content": [{"type": "refusal", "refusal": "I can't help with that."}],
    }
    server = _Server(
        _responses_stream(
            [refusal], deltas=("I can't ", "help with that."), delta_type="response.refusal.delta"
        )
    )
    client = _attach(OpenAILLMClient(api_key="sk-test"), server)
    deltas, response = await _collect(client)
    assert "".join(deltas) == "I can't help with that."
    assert response.stop_reason == "refusal"


@pytest.mark.parametrize(
    ("model", "included"),
    [("gpt-5.5", True), ("o4-mini", True), ("gpt-4o-mini", False), ("gpt-5-chat-latest", False)],
)
async def test_openai_requests_encrypted_reasoning_only_for_reasoning_models(model, included):
    server = _Server(_responses_stream([]))
    client = _attach(OpenAILLMClient(api_key="sk-test"), server)
    await _collect(client, model=model)
    assert ("include" in server.body()) is included


async def test_openai_auth_error_is_configuration_error():
    server = _Server(_error(401, "Incorrect API key"))
    client = _attach(OpenAILLMClient(api_key="sk-test"), server)
    with pytest.raises(ConfigurationError, match="OPENAI_API_KEY"):
        await _collect(client)


# ---------------------------------------------------------------------------
# Factory
# ---------------------------------------------------------------------------


def test_create_llm_client_missing_api_key_raises_configuration_error():
    """Factory short-circuits with a clear error when a required key is missing."""
    for provider, env_hint in [
        ("anthropic", "ANTHROPIC_API_KEY"),
        ("openai", "OPENAI_API_KEY"),
    ]:
        with pytest.raises(ConfigurationError, match=env_hint):
            create_llm_client(provider, api_key="")


@pytest.mark.parametrize(
    ("provider", "api_key", "cls"),
    [
        ("anthropic", "sk-test", AnthropicLLMClient),
        ("openai", "sk-test", OpenAILLMClient),
        ("ollama", "", OllamaLLMClient),
    ],
)
async def test_create_llm_client(provider: str, api_key: str, cls: type):
    client: Any = create_llm_client(
        provider, api_key=api_key, base_url="https://custom.example/v1"
    )
    assert isinstance(client, cls)
    assert str(client._client.base_url).startswith("https://custom.example/v1")
    await client.aclose()
    # aclose shuts the SDK's connection pool so it isn't finalized after the
    # event loop closes ("Event loop is closed" noise).
    assert client._client.is_closed()


def test_create_llm_client_unknown_provider():
    with pytest.raises(ValueError, match="Unknown LLM provider"):
        create_llm_client("nonexistent")


def test_llm_response_default_usage():
    r = LLMResponse(content=[TextBlock(text="x")], stop_reason="end_turn")
    assert r.usage == Usage()


def test_convert_messages_to_openai_user_mixed_text_and_tool_result():
    """User turns that carry both text and tool_result blocks should
    preserve the text as a user message alongside the tool messages."""
    msgs = [
        {
            "role": "user",
            "content": [
                {"type": "tool_result", "tool_use_id": "t1", "content": "42"},
                {"type": "text", "text": "follow-up question"},
            ],
        }
    ]
    result = _convert_messages_to_openai("sys", msgs)
    assert result[0] == {"role": "system", "content": "sys"}
    # Tool message emitted in input order.
    assert result[1] == {"role": "tool", "tool_call_id": "t1", "content": "42"}
    # Text preserved as a user message.
    assert result[2] == {"role": "user", "content": "follow-up question"}
