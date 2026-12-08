"""Hosted-mode limits on LLM turns, per user and across users.

Operator settings (environment variables):

- ``DATASIGHT_MAX_CONCURRENT_TURNS`` (default 4): turns running at once across
  all users; further turns wait in line.
- ``DATASIGHT_TURNS_PER_MINUTE`` (default 10): turns one user may start per minute.
- ``DATASIGHT_MAX_COST_USD_PER_USER_PER_DAY`` (default: no limit): estimated LLM
  cost one user may spend per UTC day, summed from the query log.

Every user may also run only one turn at a time.

ponytail: in-process state, correct for one server process; move counters to
shared storage (Redis, DynamoDB) before running several.
"""

from __future__ import annotations

import asyncio
import json
import os
import time
from collections import deque
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path


def _env_number(name: str, default: float | None) -> float | None:
    raw = os.environ.get(name, "").strip()
    if not raw:
        return default
    try:
        return float(raw)
    except ValueError:
        return default


def _today() -> str:
    return datetime.now(timezone.utc).date().isoformat()


class _CostTally:
    """Per-user, per-day cost from a query log, read incrementally."""

    def __init__(self) -> None:
        self._offset = 0
        self._costs: dict[tuple[str, str], float] = {}

    def cost(self, path: Path, user: str, day: str) -> float:
        try:
            with open(path, "rb") as f:
                f.seek(self._offset)
                chunk = f.read()
        except OSError:
            return self._costs.get((user, day), 0.0)
        end = chunk.rfind(b"\n") + 1  # leave a partly written last line for next time
        for line in chunk[:end].splitlines():
            try:
                entry = json.loads(line)
            except json.JSONDecodeError:
                continue
            if entry.get("type") != "cost" or not entry.get("estimated_cost"):
                continue
            key = (str(entry.get("user", "")), str(entry.get("timestamp", ""))[:10])
            self._costs[key] = self._costs.get(key, 0.0) + float(entry["estimated_cost"])
        self._offset += end
        return self._costs.get((user, day), 0.0)


class TurnLimiter:
    def __init__(self) -> None:
        self._active: set[str] = set()
        self._starts: dict[str, deque[float]] = {}
        self._tallies: dict[Path, _CostTally] = {}
        self._slots: asyncio.Semaphore | None = None
        self._waiting = 0

    def refusal(self, user: str, query_log: Path | None) -> str | None:
        """Why ``user`` may not start a turn now, or None if they may."""
        if user in self._active:
            return "You already have a question running. Wait for it to finish."
        per_minute = _env_number("DATASIGHT_TURNS_PER_MINUTE", 10)
        starts = self._starts.setdefault(user, deque())
        now = time.monotonic()
        while starts and now - starts[0] > 60:
            starts.popleft()
        if per_minute and len(starts) >= per_minute:
            return f"You can ask {per_minute:g} questions per minute. Try again shortly."
        budget = _env_number("DATASIGHT_MAX_COST_USD_PER_USER_PER_DAY", None)
        if budget is not None and query_log is not None:
            tally = self._tallies.setdefault(query_log, _CostTally())
            if tally.cost(query_log, user, _today()) >= budget:
                return f"You have used today's LLM budget of ${budget:.2f}."
        return None

    def _get_slots(self) -> asyncio.Semaphore:
        if self._slots is None:
            limit = _env_number("DATASIGHT_MAX_CONCURRENT_TURNS", 4) or 4
            self._slots = asyncio.Semaphore(int(limit))
        return self._slots

    def queue_position(self) -> int:
        """Place in line a turn starting now would have; 0 if it can run at once."""
        return self._waiting + 1 if self._get_slots().locked() else 0

    @asynccontextmanager
    async def turn(self, user: str) -> AsyncIterator[None]:
        """Run one turn for ``user``, waiting for a free slot first."""
        self._active.add(user)
        self._starts.setdefault(user, deque()).append(time.monotonic())
        slots = self._get_slots()
        try:
            self._waiting += 1
            try:
                await slots.acquire()
            finally:
                self._waiting -= 1
            try:
                yield
            finally:
                slots.release()
        finally:
            self._active.discard(user)
