"""
LLM client abstraction for datasight.

Provides a common async interface for interacting with different LLM providers
(Anthropic, OpenAI, Ollama) with tool-use support.

Every client implements ``stream_message``, which yields text deltas as the
model writes them and ends with one ``LLMResponse``; ``create_message``
drains that stream for callers that only want the final response.

Conversation history is kept in Anthropic's message format. Reasoning
blocks (Anthropic thinking blocks, OpenAI reasoning items) are stored as the
provider returned them and sent back only to that provider.

Retries of connection errors, 429s and 5xx responses are left to the
provider SDKs, which back off and honor ``retry-after``.
"""

from __future__ import annotations

import asyncio
import json
import time
from collections.abc import AsyncGenerator, AsyncIterator, Callable, Iterator
from contextlib import aclosing, contextmanager
from dataclasses import dataclass, field
from typing import Any, Protocol, cast

import anthropic
import openai
from anthropic.types import MessageParam, TextBlockParam, ToolUnionParam
from loguru import logger
from openai.types.chat import ChatCompletionMessageParam, ChatCompletionToolUnionParam
from openai.types.responses import Response

from datasight.exceptions import (
    ConfigurationError,
    LLMConnectionError,
    LLMError,
    LLMResponseError,
)

# Default timeout for LLM API calls (seconds).
DEFAULT_LLM_TIMEOUT: float = 120.0

# Retries the SDKs make after a connection error, 429 or 5xx response.
DEFAULT_MAX_RETRIES: int = 2

# First backoff delay (seconds) for retries datasight makes itself; doubled each time.
DEFAULT_RETRY_DELAY: float = 1.0


# Phrases and error codes each provider uses for "your prompt blew through the
# context window." Matched case-insensitively against the raw error message.
# Conservative on purpose: false positives would point users at
# SCHEMA_INCLUDE_MAX_BYTES when that isn't the actual problem.
_CONTEXT_OVERFLOW_PATTERNS: tuple[str, ...] = (
    "context length",
    "context_length",
    "context_length_exceeded",
    "maximum context",
    "prompt is too long",
    "too many tokens",
    "exceeded tokens",
    "token limit",
    "tokens_limit",
    "tokens_limit_reached",
    "request too large",
    "request body too large",
    "input is too long",
)

# Tail added to ``LLMResponseError`` when the provider's 4xx looks like a
# context-window overflow. Points at the usual culprit (schema includes) and
# the escape hatches (disable the resolver, switch to a larger-context
# backend).
_CONTEXT_OVERFLOW_HINT: str = (
    "\n\nThis looks like a context-window overflow. If your schema_description.md uses "
    "[include:Title](url) directives, the fetched pages may be pushing the prompt past "
    "this model's token limit. Options:\n"
    "  - Set SCHEMA_INCLUDE_MAX_BYTES=0 to skip include-link resolution entirely.\n"
    "  - Lower SCHEMA_INCLUDE_MAX_BYTES to a smaller per-URL cap.\n"
    "  - Switch to a larger-context backend (e.g. LLM_PROVIDER=anthropic)."
)


def _is_context_overflow_error(message: str) -> bool:
    """Return True if the provider error message smells like a context overflow."""
    if not message:
        return False
    lowered = message.lower()
    return any(pattern in lowered for pattern in _CONTEXT_OVERFLOW_PATTERNS)


def _augment_if_context_overflow(message: str) -> str:
    """Append the context-overflow hint to ``message`` when the pattern matches."""
    if _is_context_overflow_error(message):
        return message + _CONTEXT_OVERFLOW_HINT
    return message


# ---------------------------------------------------------------------------
# Common types
# ---------------------------------------------------------------------------


@dataclass
class TextBlock:
    """A text content block from an LLM response."""

    text: str


@dataclass
class ToolUseBlock:
    """A tool use request block from an LLM response."""

    id: str
    name: str
    input: dict[str, Any]


@dataclass
class ThinkingBlock:
    """Model reasoning that must go back, unchanged, to the provider that wrote it.

    ``raw`` is the provider's own block: an Anthropic ``thinking`` or
    ``redacted_thinking`` block, or an OpenAI Responses ``reasoning`` item.
    Current Claude models reject a tool-use turn whose thinking blocks were
    dropped or edited, and OpenAI reasoning models continue from their earlier
    reasoning when the item comes back.
    """

    raw: dict[str, Any]


@dataclass
class Usage:
    """Token usage statistics from an LLM response.

    ``input_tokens`` excludes cached tokens, which are counted in the two
    ``cache_*`` fields (Anthropic's convention; OpenAI's totals are split to
    match). ``elapsed_seconds`` is wall-clock time for the API call, measured
    client-side: prefill + decode + network.
    """

    input_tokens: int = 0
    output_tokens: int = 0
    cache_creation_input_tokens: int = 0
    cache_read_input_tokens: int = 0
    elapsed_seconds: float = 0.0


# Stop reasons surfaced to callers. Backends normalize provider-specific
# values into this set. ``max_tokens`` means the model hit the output budget
# mid-answer and the response is almost certainly truncated. ``refusal``
# means the provider's safety classifier declined the request.
StopReason = str  # one of: "end_turn", "tool_use", "max_tokens", "refusal"

ContentBlock = TextBlock | ToolUseBlock | ThinkingBlock


@dataclass
class LLMResponse:
    """Response from an LLM API call."""

    content: list[ContentBlock]
    stop_reason: StopReason
    usage: Usage = field(default_factory=Usage)


# Content-block types that hold model reasoning, by provider.
_ANTHROPIC_REASONING_TYPES = frozenset({"thinking", "redacted_thinking"})
_OPENAI_REASONING_TYPES = frozenset({"reasoning"})
REASONING_BLOCK_TYPES = _ANTHROPIC_REASONING_TYPES | _OPENAI_REASONING_TYPES


def serialize_content(content: list[ContentBlock]) -> list[dict[str, Any]]:
    """Serialize content blocks to Anthropic-style dicts for message history."""
    serialized: list[dict[str, Any]] = []
    for block in content:
        if isinstance(block, TextBlock):
            serialized.append({"type": "text", "text": block.text})
        elif isinstance(block, ToolUseBlock):
            serialized.append(
                {
                    "type": "tool_use",
                    "id": block.id,
                    "name": block.name,
                    "input": block.input,
                }
            )
        else:
            serialized.append(dict(block.raw))
    return serialized


def drop_blocks(messages: list[dict[str, Any]], types: frozenset[str]) -> list[dict[str, Any]]:
    """Return ``messages`` without content blocks of the given ``types``.

    Messages that hold none of them are passed through as the same objects.
    """

    def keep(block: Any) -> bool:
        return not (isinstance(block, dict) and block.get("type") in types)

    out: list[dict[str, Any]] = []
    for msg in messages:
        content = msg["content"]
        if isinstance(content, list) and not all(keep(b) for b in content):
            msg = {**msg, "content": [b for b in content if keep(b)]}
        out.append(msg)
    return out


def _parse_tool_args(raw: str | None) -> dict[str, Any]:
    """Parse a JSON tool-argument string; anything unparseable becomes ``{}``."""
    try:
        args = json.loads(raw or "{}")
    except json.JSONDecodeError:
        logger.warning(f"Failed to parse tool arguments: {raw}")
        return {}
    return args if isinstance(args, dict) else {}


@contextmanager
def _translate_errors(sdk: Any, label: str, key_hint: str) -> Iterator[None]:
    """Map an SDK's exceptions onto datasight's.

    ``sdk`` is the ``anthropic`` or ``openai`` module; both expose the same
    exception names. The SDKs have already retried connection errors, 429s and
    5xx responses by the time one of these reaches us.
    """
    try:
        yield
    except sdk.AuthenticationError as e:
        msg = f"{label} authentication failed — check {key_hint}: {e}"
        raise ConfigurationError(msg) from e
    except sdk.APITimeoutError as e:
        msg = f"{label} request timed out: {e}. Raise LLM_TIMEOUT or try a smaller model."
        raise LLMConnectionError(msg) from e
    except sdk.APIConnectionError as e:
        msg = f"Failed to connect to {label} API: {e}"
        raise LLMConnectionError(msg) from e
    except sdk.APIStatusError as e:
        raise LLMResponseError(_augment_if_context_overflow(f"{label} API error: {e}")) from e


class _StreamDropped(LLMConnectionError):
    """The connection was lost while a response body streamed in."""


@contextmanager
def _stream_body(sdk: Any, label: str) -> Iterator[None]:
    """Mark a connection lost while a response body streams in.

    The SDKs raise ``APIConnectionError`` both for a failed request, which
    they have already retried, and for a body that breaks off, which they
    have not. ``_StreamDropped`` lets the retry checks tell the two apart.
    """
    try:
        yield
    except sdk.APIConnectionError as e:
        cause = e.__cause__ or e
        msg = f"Connection to {label} API dropped: {cause}"
        raise _StreamDropped(msg) from cause


async def _retry_before_output(
    open_stream: Callable[[], AsyncGenerator[str | LLMResponse, None]],
    should_retry: Callable[[LLMError], bool],
) -> AsyncGenerator[str | LLMResponse, None]:
    """Re-open a stream that failed before it yielded anything.

    Once text has gone to the caller a retry would repeat it, so later
    failures are raised. ``should_retry`` gets the translated error; its
    ``__cause__`` is the SDK error behind it.
    """
    for attempt in range(DEFAULT_MAX_RETRIES + 1):
        started = False
        try:
            async with aclosing(open_stream()) as stream:
                async for item in stream:
                    started = True
                    yield item
            return
        except LLMError as e:
            if started or attempt == DEFAULT_MAX_RETRIES or not should_retry(e):
                raise
            delay = DEFAULT_RETRY_DELAY * 2**attempt
            logger.warning(f"Retrying LLM call in {delay:.0f}s: {e}")
            await asyncio.sleep(delay)


def _anthropic_retryable(exc: LLMError) -> bool:
    """Errors after the stream opened, which the SDK does not retry."""
    if isinstance(exc, _StreamDropped):
        return True
    cause = exc.__cause__
    if isinstance(cause, anthropic.APIStatusError) and cause.status_code == 200:
        # An ``error`` event inside a 200 stream, such as ``overloaded_error``.
        error = cause.body.get("error") if isinstance(cause.body, dict) else None
        kind = error.get("type") if isinstance(error, dict) else None
        return kind in ("overloaded_error", "api_error")
    return False


def _ollama_retryable(exc: LLMError) -> bool:
    """A busy (503) or failing Ollama server; not timeouts or a server that isn't running."""
    cause = exc.__cause__
    return isinstance(cause, openai.APIStatusError) and (
        cause.status_code == 429 or cause.status_code >= 500
    )


async def _final_response(stream: AsyncIterator[str | LLMResponse]) -> LLMResponse:
    """Drain a ``stream_message`` iterator and return its ``LLMResponse``."""
    response: LLMResponse | None = None
    async for item in stream:
        if isinstance(item, LLMResponse):
            response = item
    if response is None:
        msg = "LLM stream ended without a response"
        raise LLMResponseError(msg)
    return response


class LLMClient(Protocol):
    """Protocol for LLM backends."""

    def stream_message(
        self,
        *,
        model: str,
        system: str,
        messages: list[dict[str, Any]],
        tools: list[dict[str, Any]],
        max_tokens: int,
    ) -> AsyncGenerator[str | LLMResponse, None]:
        """Stream a response: text deltas (``str``) as they arrive, then one ``LLMResponse``.

        A caller that may stop early must close the generator (for example
        with ``contextlib.aclosing``) so the provider's HTTP stream is
        released promptly.

        ``messages`` is the conversation history in Anthropic's format and
        ``tools`` are Anthropic-style tool definitions; each backend converts
        them for its own API.
        """
        ...

    async def create_message(
        self,
        *,
        model: str,
        system: str,
        messages: list[dict[str, Any]],
        tools: list[dict[str, Any]],
        max_tokens: int,
    ) -> LLMResponse:
        """Return the complete response (``stream_message`` without the deltas)."""
        ...

    async def aclose(self) -> None:
        """Close the underlying HTTP connection pool.

        Call this before the event loop shuts down. Without it the
        SDK's HTTP client gets garbage-collected after the loop is
        already closed, which prints a noisy "Event loop is closed"
        traceback from asyncio.
        """
        ...


# ---------------------------------------------------------------------------
# Anthropic implementation
# ---------------------------------------------------------------------------


class AnthropicLLMClient:
    """LLM client backed by the Anthropic Messages API."""

    def __init__(
        self,
        api_key: str,
        base_url: str | None = None,
        timeout: float = DEFAULT_LLM_TIMEOUT,
    ):
        self._client = anthropic.AsyncAnthropic(
            api_key=api_key,
            base_url=base_url,
            timeout=timeout,
            max_retries=DEFAULT_MAX_RETRIES,
        )

    def stream_message(
        self,
        *,
        model: str,
        system: str,
        messages: list[dict[str, Any]],
        tools: list[dict[str, Any]],
        max_tokens: int,
    ) -> AsyncGenerator[str | LLMResponse, None]:
        """Stream a response from the Anthropic API."""
        return _retry_before_output(
            lambda: self._stream_once(
                model=model, system=system, messages=messages, tools=tools, max_tokens=max_tokens
            ),
            _anthropic_retryable,
        )

    async def _stream_once(
        self,
        *,
        model: str,
        system: str,
        messages: list[dict[str, Any]],
        tools: list[dict[str, Any]],
        max_tokens: int,
    ) -> AsyncGenerator[str | LLMResponse, None]:
        # Cache breakpoints: the last tool (covers every tool), the system
        # prompt, and the top-level ``cache_control``, which marks the end of
        # the conversation so each call in a multi-step turn reads the
        # previous calls from cache.
        #
        # Tool ORDER is load-bearing: the prompt cache keys off the exact
        # serialized prefix, so callers must pass tools in a stable order.
        # Shallow-copy each tool dict so stamping cache_control doesn't
        # mutate the caller's list.
        cached_tools: list[dict[str, Any]] = [dict(t) for t in tools]
        if cached_tools:
            cached_tools[-1]["cache_control"] = {"type": "ephemeral"}
        # No ``temperature``: current Claude models reject any non-default value.
        t0 = time.monotonic()
        with _translate_errors(anthropic, "Anthropic", "ANTHROPIC_API_KEY"):
            async with self._client.messages.stream(
                model=model,
                max_tokens=max_tokens,
                system=[
                    cast(
                        TextBlockParam,
                        {"type": "text", "text": system, "cache_control": {"type": "ephemeral"}},
                    )
                ],
                tools=cast("list[ToolUnionParam]", cached_tools),
                messages=cast(
                    "list[MessageParam]", drop_blocks(messages, _OPENAI_REASONING_TYPES)
                ),
                cache_control={"type": "ephemeral"},
            ) as stream:
                with _stream_body(anthropic, "Anthropic"):
                    async for text in stream.text_stream:
                        yield text
                message = await stream.get_final_message()
        yield _anthropic_response(message, time.monotonic() - t0)

    async def create_message(
        self,
        *,
        model: str,
        system: str,
        messages: list[dict[str, Any]],
        tools: list[dict[str, Any]],
        max_tokens: int,
    ) -> LLMResponse:
        """Return the complete response from the Anthropic API."""
        return await _final_response(
            self.stream_message(
                model=model, system=system, messages=messages, tools=tools, max_tokens=max_tokens
            )
        )

    async def aclose(self) -> None:
        """Close the SDK's HTTP connection pool."""
        await self._client.close()


def _anthropic_response(message: anthropic.types.Message, elapsed: float) -> LLMResponse:
    content: list[ContentBlock] = []
    for block in message.content:
        if block.type == "text":
            content.append(TextBlock(text=block.text))
        elif block.type == "tool_use":
            content.append(ToolUseBlock(id=block.id, name=block.name, input=dict(block.input)))
        elif block.type in _ANTHROPIC_REASONING_TYPES:
            content.append(ThinkingBlock(raw=block.model_dump(exclude_none=True)))

    stop: StopReason = (
        message.stop_reason
        if message.stop_reason in ("tool_use", "max_tokens", "refusal")
        else "end_turn"
    )
    usage = message.usage
    return LLMResponse(
        content=content,
        stop_reason=stop,
        usage=Usage(
            input_tokens=usage.input_tokens,
            output_tokens=usage.output_tokens,
            cache_creation_input_tokens=usage.cache_creation_input_tokens or 0,
            cache_read_input_tokens=usage.cache_read_input_tokens or 0,
            elapsed_seconds=elapsed,
        ),
    )


# ---------------------------------------------------------------------------
# Ollama implementation (OpenAI Chat Completions)
# ---------------------------------------------------------------------------


def _stringify_tool_result_content(raw: Any) -> str:
    """Coerce an Anthropic-style ``tool_result.content`` payload to a string.

    Anthropic allows ``tool_result.content`` to be either a string or a list
    of content blocks (text, image, etc.). OpenAI tool outputs only accept a
    string, so list-shaped payloads are flattened: text blocks are
    concatenated, and anything else is JSON-serialized so we don't silently
    drop information downstream.
    """
    if raw is None:
        return ""
    if isinstance(raw, str):
        return raw
    if isinstance(raw, list):
        parts: list[str] = []
        for block in raw:
            if isinstance(block, dict) and block.get("type") == "text":
                parts.append(str(block.get("text", "")))
            else:
                parts.append(json.dumps(block, default=str))
        return "\n".join(parts)
    return json.dumps(raw, default=str)


def _convert_tools_to_openai(tools: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Convert Anthropic-style tool definitions to OpenAI function-calling format."""
    result: list[dict[str, Any]] = []
    for tool in tools:
        result.append(
            {
                "type": "function",
                "function": {
                    "name": tool["name"],
                    "description": tool.get("description", ""),
                    "parameters": tool.get("input_schema", {}),
                },
            }
        )
    return result


def _convert_messages_to_openai(  # noqa: C901
    system: str, messages: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    """Convert Anthropic message format to OpenAI chat format.

    Reasoning blocks are dropped: they only mean something to the provider
    that wrote them.
    """
    out: list[dict[str, Any]] = [{"role": "system", "content": system}]

    for msg in messages:
        role = msg["role"]
        content = msg["content"]

        if role == "user" and isinstance(content, str):
            out.append({"role": "user", "content": content})

        elif role == "user" and isinstance(content, list):
            # User turn may carry tool_result blocks (one OpenAI "tool"
            # message per block) and/or plain text blocks (a single "user"
            # message). We emit them in input order so conversation state
            # stays consistent.
            text_parts: list[str] = []
            for item in content:
                if not isinstance(item, dict):
                    logger.debug(f"Skipping non-dict user content block: {type(item).__name__}")
                    continue
                block_type = item.get("type")
                if block_type == "tool_result":
                    out.append(
                        {
                            "role": "tool",
                            "tool_call_id": item["tool_use_id"],
                            "content": _stringify_tool_result_content(item.get("content")),
                        }
                    )
                elif block_type == "text":
                    text_parts.append(item.get("text", ""))
                else:
                    logger.debug(f"Skipping unexpected user content block type: {block_type!r}")
            if text_parts:
                out.append({"role": "user", "content": "\n".join(text_parts)})

        elif role == "assistant" and isinstance(content, str):
            out.append({"role": "assistant", "content": content})

        elif role == "assistant" and isinstance(content, list):
            # Assistant message with potential tool calls
            text_parts = []
            tool_calls: list[dict[str, Any]] = []
            for block in content:
                if not isinstance(block, dict):
                    logger.debug(
                        f"Skipping non-dict assistant content block: {type(block).__name__}"
                    )
                    continue
                block_type = block.get("type")
                if block_type == "text":
                    text_parts.append(block["text"])
                elif block_type == "tool_use":
                    tool_calls.append(
                        {
                            "id": block["id"],
                            "type": "function",
                            "function": {
                                "name": block["name"],
                                "arguments": json.dumps(block["input"]),
                            },
                        }
                    )
                elif block_type not in REASONING_BLOCK_TYPES:
                    logger.debug(
                        f"Skipping unexpected assistant content block type: {block_type!r}"
                    )

            assistant_msg: dict[str, Any] = {"role": "assistant"}
            if text_parts:
                assistant_msg["content"] = "\n".join(text_parts)
            else:
                assistant_msg["content"] = None
            if tool_calls:
                assistant_msg["tool_calls"] = tool_calls
            out.append(assistant_msg)

    return out


class OllamaLLMClient:
    """LLM client backed by Ollama's OpenAI-compatible Chat Completions API."""

    def __init__(
        self,
        base_url: str = "http://localhost:11434/v1",
        timeout: float = DEFAULT_LLM_TIMEOUT,
    ):
        # No SDK retries. A timeout from a local model means "this model is
        # slow on this prompt", and a connection error means the server isn't
        # running; retrying makes the user wait longer for the same failure.
        # A busy server (503) is retried in ``stream_message``.
        self._client = openai.AsyncOpenAI(
            base_url=base_url, api_key="ollama", timeout=timeout, max_retries=0
        )

    def stream_message(
        self,
        *,
        model: str,
        system: str,
        messages: list[dict[str, Any]],
        tools: list[dict[str, Any]],
        max_tokens: int,
    ) -> AsyncGenerator[str | LLMResponse, None]:
        """Stream a response from Ollama."""
        return _retry_before_output(
            lambda: self._stream_once(
                model=model, system=system, messages=messages, tools=tools, max_tokens=max_tokens
            ),
            _ollama_retryable,
        )

    async def _stream_once(  # noqa: C901
        self,
        *,
        model: str,
        system: str,
        messages: list[dict[str, Any]],
        tools: list[dict[str, Any]],
        max_tokens: int,
    ) -> AsyncGenerator[str | LLMResponse, None]:
        text_parts: list[str] = []
        # Tool calls arrive in fragments keyed by index: id and name first,
        # then the JSON arguments in pieces.
        calls: dict[int, dict[str, str]] = {}
        finish: str | None = None
        usage = None
        t0 = time.monotonic()
        with _translate_errors(openai, "Ollama", "the API key for this provider"):
            stream = await self._client.chat.completions.create(
                model=model,
                messages=cast(
                    "list[ChatCompletionMessageParam]",
                    _convert_messages_to_openai(system, messages),
                ),
                tools=cast("list[ChatCompletionToolUnionParam]", _convert_tools_to_openai(tools))
                if tools
                else openai.omit,
                max_tokens=max_tokens,
                temperature=0,
                stream=True,
                stream_options={"include_usage": True},
            )
            # Close the HTTP response even if the caller stops early.
            with _stream_body(openai, "Ollama"):
                async with stream:
                    async for chunk in stream:
                        if chunk.usage:
                            usage = chunk.usage
                        for choice in chunk.choices:
                            delta = choice.delta
                            if delta.content:
                                text_parts.append(delta.content)
                                yield delta.content
                            for tc in delta.tool_calls or []:
                                # Ollama sends each call whole and may omit the index.
                                index = tc.index if tc.index is not None else len(calls)
                                call = calls.setdefault(
                                    index, {"id": "", "name": "", "arguments": ""}
                                )
                                call["id"] = tc.id or call["id"]
                                if tc.function:
                                    call["name"] += tc.function.name or ""
                                    call["arguments"] += tc.function.arguments or ""
                            finish = choice.finish_reason or finish
        elapsed = time.monotonic() - t0
        if finish is None:
            msg = "Ollama stream ended before the model finished its response"
            raise LLMResponseError(msg)

        content: list[ContentBlock] = []
        if text_parts:
            content.append(TextBlock(text="".join(text_parts)))
        for call in calls.values():
            content.append(
                ToolUseBlock(
                    id=call["id"], name=call["name"], input=_parse_tool_args(call["arguments"])
                )
            )
        # ``finish_reason == "length"`` outranks ``tool_use``: a truncated
        # tool call has half its arguments, so surface max_tokens and let the
        # agent show the truncation notice instead of running a broken call.
        if finish == "length":
            stop: StopReason = "max_tokens"
        elif calls:
            stop = "tool_use"
        else:
            stop = "end_turn"
        yield LLMResponse(
            content=content,
            stop_reason=stop,
            usage=Usage(
                input_tokens=usage.prompt_tokens if usage else 0,
                output_tokens=usage.completion_tokens if usage else 0,
                elapsed_seconds=elapsed,
            ),
        )

    async def create_message(
        self,
        *,
        model: str,
        system: str,
        messages: list[dict[str, Any]],
        tools: list[dict[str, Any]],
        max_tokens: int,
    ) -> LLMResponse:
        """Return the complete response from Ollama."""
        return await _final_response(
            self.stream_message(
                model=model, system=system, messages=messages, tools=tools, max_tokens=max_tokens
            )
        )

    async def aclose(self) -> None:
        """Close the SDK's HTTP connection pool."""
        await self._client.close()


# ---------------------------------------------------------------------------
# OpenAI Responses implementation
# ---------------------------------------------------------------------------

OPENAI_BASE_URL = "https://api.openai.com/v1"


def _convert_tools_to_responses(tools: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Convert Anthropic-style tool definitions to Responses function tools."""
    return [
        {
            "type": "function",
            "name": tool["name"],
            "description": tool.get("description", ""),
            "parameters": tool.get("input_schema", {}),
            # The Responses API defaults to strict schemas, which need every
            # property required; only tools written for it opt in.
            "strict": bool(tool.get("strict", False)),
        }
        for tool in tools
    ]


def _convert_messages_to_responses(messages: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Convert Anthropic message format to Responses API input items."""
    items: list[dict[str, Any]] = []
    for msg in messages:
        role = msg["role"]
        content = msg["content"]
        if isinstance(content, str):
            items.append({"role": role, "content": content})
            continue
        for block in content:
            block_type = block.get("type") if isinstance(block, dict) else None
            if block_type == "text":
                items.append({"role": role, "content": block["text"]})
            elif block_type == "tool_use":
                items.append(
                    {
                        "type": "function_call",
                        "call_id": block["id"],
                        "name": block["name"],
                        "arguments": json.dumps(block["input"]),
                    }
                )
            elif block_type == "tool_result":
                items.append(
                    {
                        "type": "function_call_output",
                        "call_id": block["tool_use_id"],
                        "output": _stringify_tool_result_content(block.get("content")),
                    }
                )
            elif block_type in _OPENAI_REASONING_TYPES:
                items.append(block)
    return items


class OpenAILLMClient:
    """LLM client backed by the OpenAI Responses API.

    Since GPT-5.4, Chat Completions accepts function tools only with
    ``reasoning_effort="none"``, and some current models reject that value,
    so the agent's tools need the Responses API.
    """

    def __init__(
        self,
        api_key: str,
        base_url: str = OPENAI_BASE_URL,
        timeout: float = DEFAULT_LLM_TIMEOUT,
    ):
        self._client = openai.AsyncOpenAI(
            base_url=base_url, api_key=api_key, timeout=timeout, max_retries=DEFAULT_MAX_RETRIES
        )

    async def stream_message(
        self,
        *,
        model: str,
        system: str,
        messages: list[dict[str, Any]],
        tools: list[dict[str, Any]],
        max_tokens: int,
    ) -> AsyncGenerator[str | LLMResponse, None]:
        """Stream a response from the Responses API."""
        final = None
        t0 = time.monotonic()
        with _translate_errors(openai, "OpenAI", "OPENAI_API_KEY"):
            stream = await self._client.responses.create(
                model=model,
                instructions=system,
                input=cast(Any, _convert_messages_to_responses(messages)),
                tools=cast(Any, _convert_tools_to_responses(tools)) if tools else openai.omit,
                max_output_tokens=max_tokens,
                # Keep conversations out of OpenAI's storage. The encrypted
                # reasoning lets later calls in a turn pick up the model's
                # earlier reasoning without it.
                store=False,
                include=(
                    ["reasoning.encrypted_content"] if _openai_reasons(model) else openai.omit
                ),
                stream=True,
            )
            # Close the HTTP response even if the caller stops early.
            with _stream_body(openai, "OpenAI"):
                async with stream:
                    async for event in stream:
                        if (
                            event.type == "response.output_text.delta"
                            or event.type == "response.refusal.delta"
                        ):
                            yield event.delta
                        elif (
                            event.type == "response.completed"
                            or event.type == "response.incomplete"
                        ):
                            final = event.response
                        elif event.type == "response.failed":
                            error = event.response.error
                            detail = error.message if error else "unknown error"
                            raise LLMResponseError(
                                _augment_if_context_overflow(f"OpenAI API error: {detail}")
                            )
                        elif event.type == "error":
                            raise LLMResponseError(
                                _augment_if_context_overflow(f"OpenAI API error: {event.message}")
                            )
        if final is None:
            msg = "OpenAI stream ended without a response"
            raise LLMResponseError(msg)
        yield _responses_response(final, time.monotonic() - t0)

    async def create_message(
        self,
        *,
        model: str,
        system: str,
        messages: list[dict[str, Any]],
        tools: list[dict[str, Any]],
        max_tokens: int,
    ) -> LLMResponse:
        """Return the complete response from the Responses API."""
        return await _final_response(
            self.stream_message(
                model=model, system=system, messages=messages, tools=tools, max_tokens=max_tokens
            )
        )

    async def aclose(self) -> None:
        """Close the SDK's HTTP connection pool."""
        await self._client.close()


def _openai_reasons(model: str) -> bool:
    """Whether an OpenAI model returns reasoning items.

    Non-reasoning models reject ``include=["reasoning.encrypted_content"]``.
    """
    # ponytail: name heuristic; unknown models are assumed to reason.
    return not model.startswith(("gpt-3", "gpt-4", "chatgpt")) and "-chat" not in model


def _responses_response(response: Response, elapsed: float) -> LLMResponse:
    content: list[ContentBlock] = []
    refused = False
    for item in response.output:
        if item.type == "reasoning":
            content.append(ThinkingBlock(raw=item.model_dump(exclude_none=True)))
        elif item.type == "message":
            refused = refused or any(part.type == "refusal" for part in item.content)
            text = "".join(
                part.text if part.type == "output_text" else part.refusal for part in item.content
            )
            if text:
                content.append(TextBlock(text=text))
        elif item.type == "function_call":
            content.append(
                ToolUseBlock(
                    id=item.call_id, name=item.name, input=_parse_tool_args(item.arguments)
                )
            )

    details = response.incomplete_details
    if response.status == "incomplete":
        # Cut short: never report it as a normal finish or run its tool calls.
        filtered = details is not None and details.reason == "content_filter"
        stop: StopReason = "refusal" if filtered else "max_tokens"
    elif refused:
        stop = "refusal"
    elif any(isinstance(b, ToolUseBlock) for b in content):
        stop = "tool_use"
    else:
        stop = "end_turn"

    usage = response.usage
    cached = usage.input_tokens_details.cached_tokens if usage else 0
    return LLMResponse(
        content=content,
        stop_reason=stop,
        usage=Usage(
            input_tokens=(usage.input_tokens - cached) if usage else 0,
            output_tokens=usage.output_tokens if usage else 0,
            cache_read_input_tokens=cached,
            elapsed_seconds=elapsed,
        ),
    )


# ---------------------------------------------------------------------------
# Factory
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class _ProviderSpec:
    """Single source of truth for a provider entry in the factory.

    ``api_key_env`` is ``None`` for providers that don't need a user key
    (Ollama runs locally and accepts any placeholder).
    """

    label: str
    default_base_url: str | None
    api_key_env: str | None


# Order is not significant; dict keys are the provider names accepted by the
# public factory. Adding a new provider is a one-place change: register it
# here, handle it in the ``match`` below, and add it to the ``LLMProvider``
# Literal in ``datasight.settings`` (kept in sync with ``SUPPORTED_PROVIDERS``
# below).
_PROVIDERS: dict[str, _ProviderSpec] = {
    "anthropic": _ProviderSpec(
        label="Anthropic",
        default_base_url=None,
        api_key_env="ANTHROPIC_API_KEY",
    ),
    "openai": _ProviderSpec(
        label="OpenAI",
        default_base_url=OPENAI_BASE_URL,
        api_key_env="OPENAI_API_KEY",
    ),
    "ollama": _ProviderSpec(
        label="Ollama",
        default_base_url="http://localhost:11434/v1",
        api_key_env=None,
    ),
}

# Public snapshot of provider names the factory accepts. Used by
# ``datasight.settings`` for runtime validation so the provider list lives in
# one place.
SUPPORTED_PROVIDERS: frozenset[str] = frozenset(_PROVIDERS)


# Default output-token budget per call. Thinking and reasoning count against
# it (current Claude and OpenAI models, qwen3 via Ollama), so it needs far more
# room than the visible answer.
DEFAULT_MAX_OUTPUT_TOKENS: int = 16384


def create_llm_client(
    provider: str,
    api_key: str = "",
    base_url: str | None = None,
    timeout: float = DEFAULT_LLM_TIMEOUT,
    *,
    model: str | None = None,
) -> LLMClient:
    """Create an LLM client for the given provider.

    Parameters
    ----------
    provider:
        Provider name: "anthropic", "openai", or "ollama".
    api_key:
        API key for the provider. Required for all providers except Ollama.
    base_url:
        Optional custom base URL.
    timeout:
        Per-request timeout in seconds.
    model:
        Optional model name used only for the startup log line. Does not
        affect client behavior — the model is still selected per call via
        ``create_message``.

    Returns
    -------
    An LLM client instance.

    Raises
    ------
    ConfigurationError:
        If ``provider`` requires an API key and none was supplied.
    LLMConnectionError:
        If client initialization fails.
    ValueError:
        If ``provider`` is not recognized.
    """
    spec = _PROVIDERS.get(provider)
    if spec is None:
        msg = f"Unknown LLM provider: {provider}"
        raise ValueError(msg)

    if spec.api_key_env is not None and not api_key:
        msg = (
            f"No API key configured for provider {provider!r}. "
            f"Set {spec.api_key_env} or configure the LLM connection."
        )
        raise ConfigurationError(msg)

    url = base_url or spec.default_base_url
    model_suffix = f" (model={model})" if model else ""
    if url:
        logger.info(f"Using {spec.label} LLM backend: {url}{model_suffix}")
    else:
        logger.info(f"Using {spec.label} LLM backend{model_suffix}")

    match provider:
        case "ollama":
            # url is non-None: Ollama has a default_base_url.
            assert url is not None
            return OllamaLLMClient(base_url=url, timeout=timeout)
        case "openai":
            assert url is not None
            return OpenAILLMClient(api_key=api_key, base_url=url, timeout=timeout)
        case "anthropic":
            return AnthropicLLMClient(api_key=api_key, base_url=url, timeout=timeout)
        case _:  # pragma: no cover — guarded by _PROVIDERS lookup above
            msg = f"Unknown LLM provider: {provider}"
            raise ValueError(msg)
