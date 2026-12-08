"""
Query logger for datasight.

Records a structured entry for every SQL query executed, capturing timing,
results, and errors for auditing and learning, plus a cost entry per turn.
Entries go to the project's ``query_log`` table, or to a JSONL file when
``QUERY_LOG_PATH`` names one.
"""

from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from loguru import logger

from datasight.user_store import QueryLogStore


class QueryLogger:
    """Append-only query logger, writing to ``store`` or else to the JSONL file ``path``.

    Logging never raises: a failed write is logged and dropped.
    """

    def __init__(self, path: str | Path | None = None, *, store: QueryLogStore | None = None):
        if (path is None) == (store is None):
            msg = "Pass exactly one of path or store"
            raise ValueError(msg)
        self.store = store
        self.path = Path(path) if path is not None else None
        if self.path is None:
            return
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
        except OSError as e:
            # A read-only project directory must not crash callers that only
            # *might* end up logging; the writes fail and are dropped too.
            logger.warning(f"Could not create query log directory: {e}")

    def _write(self, entry: dict[str, Any]) -> None:
        try:
            if self.store is not None:
                self.store.add(entry)
                return
            assert self.path is not None
            with open(self.path, "a", encoding="utf-8") as f:
                f.write(json.dumps(entry) + "\n")
        except (OSError, sqlite3.Error) as e:
            logger.error(f"Failed to write query log: {e}")

    def log(
        self,
        *,
        session_id: str,
        user_question: str,
        tool: str,
        sql: str,
        execution_time_ms: float,
        row_count: int | None = None,
        column_count: int | None = None,
        error: str | None = None,
        turn_id: str | None = None,
    ) -> None:
        entry = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "session_id": session_id,
            "turn_id": turn_id,
            "user_question": user_question,
            "tool": tool,
            "sql": sql,
            "execution_time_ms": round(execution_time_ms, 2),
            "row_count": row_count,
            "column_count": column_count,
            "error": error,
        }
        self._write(entry)

    def log_cost(
        self,
        *,
        session_id: str,
        user_question: str,
        api_calls: int,
        input_tokens: int,
        output_tokens: int,
        cache_creation_input_tokens: int = 0,
        cache_read_input_tokens: int = 0,
        estimated_cost: float | None = None,
        turn_id: str | None = None,
    ) -> None:
        """Log a turn-level cost summary entry."""
        entry = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "session_id": session_id,
            "turn_id": turn_id,
            "user_question": user_question,
            "type": "cost",
            "api_calls": api_calls,
            "input_tokens": input_tokens,
            "output_tokens": output_tokens,
            "cache_creation_input_tokens": cache_creation_input_tokens,
            "cache_read_input_tokens": cache_read_input_tokens,
            "estimated_cost": estimated_cost,
        }
        self._write(entry)

    def read_recent(self, n: int = 50) -> list[dict]:
        """Return the last *n* log entries, oldest first."""
        if self.store is not None:
            return self.store.recent(n)
        assert self.path is not None
        if not self.path.exists():
            return []
        lines = self.path.read_text(encoding="utf-8").splitlines()
        recent = lines[-n:] if len(lines) > n else lines
        entries = []
        for line in recent:
            try:
                entries.append(json.loads(line))
            except json.JSONDecodeError:
                continue
        return entries
