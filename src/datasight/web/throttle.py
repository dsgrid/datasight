"""Hosted-mode limits on LLM turns, per user and across users.

Operator settings (environment variables):

- ``DATASIGHT_MAX_CONCURRENT_TURNS`` (default 4): turns running at once across
  all users; further turns wait in line.
- ``DATASIGHT_TURNS_PER_MINUTE`` (default 10): turns one user may start per minute.
- ``DATASIGHT_MAX_COST_USD_PER_USER_PER_DAY`` (default: no limit): estimated LLM
  cost one user may spend per UTC day, summed from the query logs in every
  project database the caller names.

Every user may also run only one turn at a time.

ponytail: in-process state, correct for one server process; move counters to
shared storage (Redis, DynamoDB) before running several.
"""

from __future__ import annotations

import asyncio
import os
import sqlite3
import time
from collections import deque
from collections.abc import AsyncIterator, Iterable
from contextlib import asynccontextmanager, closing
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


def _spent(database: Path, user: str, day: str) -> float:
    """Estimated LLM cost ``user`` logged on ``day`` in the project database ``database``."""
    # ponytail: scans the user's query log rows on every check; add an index on
    # (owner, type, created_at) if logs grow large.
    try:
        uri = f"{database.resolve().as_uri()}?mode=ro"
        with closing(sqlite3.connect(uri, uri=True)) as conn:
            row = conn.execute(
                "SELECT SUM(json_extract(data, '$.estimated_cost')) FROM query_log "
                "WHERE owner = ? AND type = 'cost' AND substr(created_at, 1, 10) = ?",
                (user, day),
            ).fetchone()
    except sqlite3.Error:  # no database yet, or one from before the query log moved here
        return 0.0
    return float(row[0] or 0.0)


# A reservation whose stream never started (the client left before the body
# was sent) is released after this long.
_STALE_RESERVATION_SECONDS = 30 * 60


class TurnLimiter:
    def __init__(self) -> None:
        self._active: dict[str, float] = {}  # user -> when their turn was admitted
        self._starts: dict[str, deque[float]] = {}
        self._slots: asyncio.Semaphore | None = None
        self._waiting = 0

    def admit(self, user: str, databases: Iterable[Path] = ()) -> str | None:
        """Reserve a turn for ``user``, or return why they may not start one.

        Checking and reserving happen in one synchronous step, so two requests
        can't both pass. Call :meth:`release` when an admitted turn ends.
        """
        refusal = self._refusal(user, databases)
        if refusal is None:
            now = time.monotonic()
            self._active[user] = now
            self._starts.setdefault(user, deque()).append(now)
        return refusal

    def release(self, user: str) -> None:
        self._active.pop(user, None)

    def _refusal(self, user: str, databases: Iterable[Path]) -> str | None:
        now = time.monotonic()
        admitted = self._active.get(user)
        if admitted is not None and now - admitted < _STALE_RESERVATION_SECONDS:
            return "You already have a question running. Wait for it to finish."
        per_minute = _env_number("DATASIGHT_TURNS_PER_MINUTE", 10)
        starts = self._starts.setdefault(user, deque())
        while starts and now - starts[0] > 60:
            starts.popleft()
        if per_minute and len(starts) >= per_minute:
            return f"You can ask {per_minute:g} questions per minute. Try again shortly."
        budget = _env_number("DATASIGHT_MAX_COST_USD_PER_USER_PER_DAY", None)
        if budget is not None:
            today = _today()
            spent = sum(_spent(database, user, today) for database in set(databases))
            if spent >= budget:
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
    async def turn(self) -> AsyncIterator[None]:
        """Run one admitted turn, waiting for a free slot first."""
        slots = self._get_slots()
        self._waiting += 1
        try:
            await slots.acquire()
        finally:
            self._waiting -= 1
        try:
            yield
        finally:
            slots.release()
