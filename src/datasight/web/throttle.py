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
from collections.abc import AsyncGenerator, Awaitable, Iterable
from contextlib import asynccontextmanager, closing
from dataclasses import dataclass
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
# was sent) is released after this long. A started stream holds it until it ends.
_STALE_RESERVATION_SECONDS = 30 * 60


class TurnRefused(Exception):
    """The user may not start a turn now; the message says why."""


@dataclass(eq=False)
class Reservation:
    """One admitted turn. Set ``started`` when its stream begins."""

    user: str
    admitted: float
    started: bool = False


class TurnLimiter:
    def __init__(self) -> None:
        self._active: dict[str, Reservation] = {}
        self._starts: dict[str, deque[float]] = {}
        self._slots: asyncio.Semaphore | None = None
        self._limit = 0
        self._in_turns = 0  # turns running or waiting for a slot

    def admit(self, user: str, databases: Iterable[Path] = ()) -> Reservation:
        """Reserve a turn for ``user``, or raise :class:`TurnRefused`.

        Checking and reserving happen in one synchronous step, so two requests
        can't both pass. Call :meth:`release` when an admitted turn ends.
        """
        refusal = self._refusal(user, databases)
        if refusal is not None:
            raise TurnRefused(refusal)
        now = time.monotonic()
        reservation = self._active[user] = Reservation(user, now)
        self._starts.setdefault(user, deque()).append(now)
        return reservation

    def release(self, reservation: Reservation) -> None:
        # Only its own: an expired reservation's late release must not free a newer one.
        if self._active.get(reservation.user) is reservation:
            del self._active[reservation.user]

    def _refusal(self, user: str, databases: Iterable[Path]) -> str | None:
        now = time.monotonic()
        active = self._active.get(user)
        if active is not None and (
            active.started or now - active.admitted < _STALE_RESERVATION_SECONDS
        ):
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
            self._limit = int(_env_number("DATASIGHT_MAX_CONCURRENT_TURNS", 4) or 4)
            self._slots = asyncio.Semaphore(self._limit)
        return self._slots

    def queue_position(self) -> int:
        """Place in line a turn starting now would have; 0 if it can run at once."""
        self._get_slots()
        return max(0, self._in_turns - self._limit + 1)

    @asynccontextmanager
    async def turn(self) -> AsyncGenerator[tuple[int, Awaitable[object]]]:
        """Join the line for a slot at once; yield (place in line, wait for the slot).

        The place is taken before the caller does anything that may suspend
        (such as telling the client it is queued), so the line keeps its order.
        """
        slots = self._get_slots()
        position = self.queue_position()
        self._in_turns += 1
        acquiring = asyncio.ensure_future(slots.acquire())  # in line now, in arrival order
        try:
            yield position, acquiring
        finally:
            self._in_turns -= 1
            if acquiring.done() and not acquiring.cancelled():
                slots.release()
            else:
                acquiring.cancel()  # Semaphore passes a slot it was just given to the next
