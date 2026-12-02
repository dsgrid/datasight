"""Shared token-cost helpers for datasight.

Both the web server and CLI ``ask`` path need to summarize per-turn LLM
cost (api calls, token counts, estimated dollar cost) and hand that
summary to ``QueryLogger.log_cost``. Keeping the pricing table and the
summary builder here avoids the CLI importing from ``datasight.web``.
"""

from __future__ import annotations

from typing import Any

from loguru import logger


# Price per million tokens, USD: (input, output, cache read). Anthropic bills
# cache writes at 1.25x input; OpenAI caches automatically and reports no
# writes. Prices as of 2026-12-02 from https://platform.claude.com/docs/en/about-claude/pricing
# and https://developers.openai.com/api/docs/pricing.
# ponytail: one rate card per model; prompts over 100K tokens on Claude Haiku 5.5
# and over 272K on OpenAI's flagship models are billed higher than estimated.
MODEL_PRICING: dict[str, tuple[float, float, float]] = {
    # Anthropic
    "claude-fable-5-2": (8.0, 40.0, 0.20),
    "claude-opus-5-5": (4.0, 20.0, 0.20),
    "claude-sonnet-5-5": (2.0, 10.0, 0.10),
    "claude-haiku-5-5": (0.10, 0.50, 0.01),
    "claude-sonnet-4-6": (3.0, 15.0, 0.30),
    "claude-haiku-4-5": (1.0, 5.0, 0.10),
    "claude-haiku-4-5-20251001": (1.0, 5.0, 0.10),
    # OpenAI
    "gpt-6.2-astra": (8.0, 40.0, 0.40),
    "gpt-6.2-sol": (2.0, 10.0, 0.10),
    "gpt-6.1-terra": (1.0, 5.0, 0.05),
    "gpt-6-luna": (0.10, 0.50, 0.01),
    "gpt-5.4-mini": (0.75, 4.50, 0.075),
    "gpt-4.1": (2.0, 8.0, 0.50),
    "gpt-4.1-mini": (0.40, 1.60, 0.10),
    "gpt-4o": (2.50, 10.0, 1.25),
    "gpt-4o-mini": (0.15, 0.60, 0.075),
}

# Providers that bill per token and are covered by ``MODEL_PRICING``. Local
# Ollama models cost nothing per token, so they get no dollar estimate.
_PROVIDERS_WITH_PRICING = {"anthropic", "openai"}


def build_cost_data(
    model: str,
    api_calls: int,
    input_tokens: int,
    output_tokens: int,
    *,
    cache_creation_input_tokens: int = 0,
    cache_read_input_tokens: int = 0,
    elapsed_seconds: float | None = None,
    provider: str | None = None,
) -> dict[str, Any]:
    """Build a cost/token summary dict for a single turn.

    When ``provider`` is supplied and is not in :data:`_PROVIDERS_WITH_PRICING`
    (e.g. ``"ollama"``), ``estimated_cost`` is left as ``None`` even if the
    model name happens to be in ``MODEL_PRICING``.

    When ``elapsed_seconds`` is supplied and positive, ``elapsed_seconds``,
    ``output_tokens_per_sec`` and ``total_tokens_per_sec`` are added to the
    returned dict. ``output_tokens_per_sec`` is a wall-clock aggregate —
    it includes prefill + decode + network, so it's a lower bound on the
    model's true decode rate.
    """
    data: dict[str, Any] = {
        "api_calls": api_calls,
        "input_tokens": input_tokens,
        "output_tokens": output_tokens,
        "cache_creation_input_tokens": cache_creation_input_tokens,
        "cache_read_input_tokens": cache_read_input_tokens,
        "estimated_cost": None,
    }
    if elapsed_seconds is not None and elapsed_seconds > 0:
        data["elapsed_seconds"] = round(elapsed_seconds, 4)
        data["output_tokens_per_sec"] = round(output_tokens / elapsed_seconds, 2)
        data["total_tokens_per_sec"] = round((input_tokens + output_tokens) / elapsed_seconds, 2)
    if provider is None or provider in _PROVIDERS_WITH_PRICING:
        pricing = MODEL_PRICING.get(model)
        if pricing:
            input_price, output_price, cache_read_price = pricing
            cost = (
                input_tokens * input_price
                + output_tokens * output_price
                + cache_creation_input_tokens * input_price * 1.25
                + cache_read_input_tokens * cache_read_price
            ) / 1_000_000
            data["estimated_cost"] = round(cost, 6)
    return data


def log_query_cost(
    model: str,
    api_calls: int,
    input_tokens: int,
    output_tokens: int,
    *,
    cache_creation_input_tokens: int = 0,
    cache_read_input_tokens: int = 0,
    elapsed_seconds: float | None = None,
    provider: str | None = None,
) -> None:
    """Emit a one-line loguru summary of token usage and estimated cost."""
    data = build_cost_data(
        model,
        api_calls,
        input_tokens,
        output_tokens,
        cache_creation_input_tokens=cache_creation_input_tokens,
        cache_read_input_tokens=cache_read_input_tokens,
        elapsed_seconds=elapsed_seconds,
        provider=provider,
    )
    cost = data["estimated_cost"]
    cost_str = f" est_cost=${cost:.4f}" if cost is not None else ""
    rate_str = ""
    if "elapsed_seconds" in data:
        rate_str = (
            f" elapsed={data['elapsed_seconds']:.2f}s out_tps={data['output_tokens_per_sec']:.1f}"
        )
    logger.info(
        f"[tokens] QUERY TOTAL: api_calls={api_calls} "
        f"input={input_tokens} output={output_tokens} "
        f"cache_create={cache_creation_input_tokens} cache_read={cache_read_input_tokens}"
        f"{rate_str}"
        f"{cost_str}"
    )
