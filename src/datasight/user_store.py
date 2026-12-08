"""User content for one project, stored in ``<project>/.datasight/datasight.db``.

Conversations, bookmarks, reports, dashboards, dashboard templates and the
query log live in SQLite tables with an ``owner`` column, so several users can share a project. Every table keeps
the same JSON payload the earlier per-file stores wrote, in a ``data`` column.

Store classes are bound to one owner. Writes always go to that owner's rows.
``owner=None`` gives a read-only view across all owners (for admin CLI use).

Projects created before this module kept the same content as JSON files under
``.datasight/``; :func:`migrate_legacy_json` imports them.
"""

from __future__ import annotations

import json
import math
import os
import shutil
import tempfile
import sqlite3
import stat
import threading
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd

DB_NAME = "datasight.db"
LEGACY_DIR_NAME = "legacy-json"
SCHEMA_VERSION = 1

_SCHEMA = """
CREATE TABLE IF NOT EXISTS conversations (
    id TEXT PRIMARY KEY,
    owner TEXT NOT NULL,
    title TEXT NOT NULL DEFAULT '',
    data TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS conversations_owner ON conversations (owner);
CREATE TABLE IF NOT EXISTS bookmarks (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    owner TEXT NOT NULL,
    title TEXT NOT NULL DEFAULT '',
    data TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS bookmarks_owner ON bookmarks (owner);
CREATE TABLE IF NOT EXISTS reports (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    owner TEXT NOT NULL,
    title TEXT NOT NULL DEFAULT '',
    data TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS reports_owner ON reports (owner);
CREATE TABLE IF NOT EXISTS dashboards (
    owner TEXT PRIMARY KEY,
    title TEXT NOT NULL DEFAULT '',
    data TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS templates (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    owner TEXT NOT NULL,
    name TEXT NOT NULL,
    title TEXT NOT NULL DEFAULT '',
    data TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE (owner, name)
);
CREATE TABLE IF NOT EXISTS query_log (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    owner TEXT NOT NULL,
    type TEXT NOT NULL,
    session_id TEXT NOT NULL DEFAULT '',
    data TEXT NOT NULL,
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS query_log_owner ON query_log (owner, created_at);
"""


class StoreError(Exception):
    """A project's user store cannot be opened or migrated."""


class NotOwnerError(PermissionError):
    """The content belongs to another user (or the store is a read-only view)."""


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def sanitize_non_finite(value: Any) -> Any:
    """Replace NaN, ±inf and pandas missing values (not valid JSON) with None.

    Recurses into dicts, lists and tuples (tuples become lists, as in JSON).
    """
    if isinstance(value, dict):
        return {k: sanitize_non_finite(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [sanitize_non_finite(v) for v in value]
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if pd.isna(value):
        return None
    return value


def _dumps(data: Any) -> str:
    return json.dumps(sanitize_non_finite(data), allow_nan=False)


def _connect_read_only(path: Path) -> sqlite3.Connection:
    """Open ``path`` without writing to it or its directory.

    A WAL database needs a ``-shm`` file, which SQLite can't create in a
    directory the caller can't write to. Then fall back to ``immutable=1``,
    which skips locking and can miss writes not yet checkpointed by another
    process; acceptable for listing.
    """
    uri = path.resolve().as_uri()
    try:
        conn = sqlite3.connect(f"{uri}?mode=ro", uri=True, check_same_thread=False)
        conn.execute("PRAGMA user_version").fetchone()
        return conn
    except sqlite3.OperationalError:
        return sqlite3.connect(f"{uri}?mode=ro&immutable=1", uri=True, check_same_thread=False)


class ProjectDB:
    """One SQLite connection to a project's ``datasight.db``, shared by threads.

    ``read_only`` opens an existing database without creating or changing it.
    """

    def __init__(self, path: str | Path, *, read_only: bool = False) -> None:
        self.path = Path(path)
        self._lock = threading.Lock()
        if read_only:
            self._conn = _connect_read_only(self.path)
        else:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            is_new = str(self.path) != ":memory:" and not self.path.exists()
            self._conn = sqlite3.connect(self.path, check_same_thread=False)
            if is_new:
                # Before any write, so -wal and -shm get the same mode: everyone
                # who can write the project directory can use the database.
                self.path.chmod(stat.S_IMODE(self.path.parent.stat().st_mode) & 0o666)
            self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA busy_timeout=5000")
        version = self._conn.execute("PRAGMA user_version").fetchone()[0]
        if version > SCHEMA_VERSION:
            self._conn.close()
            msg = (
                f"{self.path} has schema version {version}; this datasight "
                f"supports up to {SCHEMA_VERSION}. Upgrade datasight."
            )
            raise StoreError(msg)
        # Only an older database is written here, so a user who can read
        # but not write a current one can still open it.
        if read_only or version == SCHEMA_VERSION:
            return
        with self._conn:
            self._conn.executescript(_SCHEMA)
            self._conn.execute(f"PRAGMA user_version={SCHEMA_VERSION}")

    def query(self, sql: str, params: tuple[Any, ...] = ()) -> list[sqlite3.Row]:
        with self._lock:
            return self._conn.execute(sql, params).fetchall()

    def execute(self, sql: str, params: tuple[Any, ...] = ()) -> sqlite3.Cursor:
        """Run one write in its own transaction."""
        with self._lock, self._conn:
            return self._conn.execute(sql, params)

    def owners(self) -> list[str]:
        """Distinct owners with any content, sorted."""
        rows = self.query(
            "SELECT owner FROM conversations UNION SELECT owner FROM bookmarks "
            "UNION SELECT owner FROM reports UNION SELECT owner FROM dashboards "
            "UNION SELECT owner FROM templates UNION SELECT owner FROM query_log ORDER BY owner"
        )
        return [r["owner"] for r in rows]

    def close(self) -> None:
        with self._lock:
            self._conn.close()


class _OwnedStore:
    def __init__(self, db: ProjectDB, owner: str | None) -> None:
        self._db = db
        self.owner = owner

    def _writable_owner(self) -> str:
        if self.owner is None:
            msg = "This store is a read-only view across owners"
            raise NotOwnerError(msg)
        return self.owner

    def _owner_clause(self) -> tuple[str, tuple[Any, ...]]:
        if self.owner is None:
            return "1=1", ()
        return "owner = ?", (self.owner,)


class ConversationStore(_OwnedStore):
    """Conversations keyed by session ID. Session IDs are unique across owners."""

    def __init__(self, db: ProjectDB, owner: str | None) -> None:
        super().__init__(db, owner)
        # Loaded conversations, mutated in place by the chat loop and then saved.
        # ponytail: unbounded; evict least recently used if memory grows.
        self._cache: dict[str, dict[str, Any]] = {}

    def owner_of(self, session_id: str) -> str | None:
        rows = self._db.query("SELECT owner FROM conversations WHERE id = ?", (session_id,))
        return rows[0]["owner"] if rows else None

    def exists(self, session_id: str) -> bool:
        return self.owner_of(session_id) is not None

    def get(self, session_id: str) -> dict[str, Any]:
        """Return the conversation, or a new empty one, for ``session_id``.

        Raises NotOwnerError if another owner has it.
        """
        if session_id not in self._cache:
            rows = self._db.query(
                "SELECT owner, data FROM conversations WHERE id = ?", (session_id,)
            )
            if rows and self.owner is not None and rows[0]["owner"] != self.owner:
                msg = f"Conversation {session_id} not found"
                raise NotOwnerError(msg)
            loaded = (
                json.loads(rows[0]["data"])
                if rows
                else {"title": "Untitled", "messages": [], "events": []}
            )
            # setdefault: if two threads load at once, both get the same dict.
            return self._cache.setdefault(session_id, loaded)
        return self._cache[session_id]

    def put(self, session_id: str, data: dict[str, Any]) -> None:
        """Replace the conversation for ``session_id`` and save it."""
        self._cache[session_id] = data
        self.save(session_id)

    def replace(self, session_id: str, data: dict[str, Any]) -> None:
        """Save ``data`` as ``session_id``, taking it over from whoever owns it.

        One upsert, so a failure leaves the existing conversation intact.
        """
        self._cache[session_id] = data
        self.save(session_id, take_over=True)

    def save(self, session_id: str, *, take_over: bool = False) -> None:
        owner = self._writable_owner()
        data = self._cache.get(session_id)
        if data is None:
            return
        now = _now()
        # The owner check is part of the upsert, so two first saves can't race.
        update = "owner = excluded.owner, created_at = excluded.created_at, " if take_over else ""
        where = "" if take_over else " WHERE conversations.owner = excluded.owner"
        cursor = self._db.execute(
            "INSERT INTO conversations (id, owner, title, data, created_at, updated_at) "
            f"VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT (id) DO UPDATE SET {update}"
            "title = excluded.title, data = excluded.data, updated_at = excluded.updated_at"
            + where,
            (session_id, owner, str(data.get("title") or ""), _dumps(data), now, now),
        )
        if cursor.rowcount == 0:
            msg = f"Session {session_id} belongs to another user"
            raise NotOwnerError(msg)

    def delete(self, session_id: str) -> None:
        owner = self._writable_owner()
        self._cache.pop(session_id, None)
        self._db.execute(
            "DELETE FROM conversations WHERE id = ? AND owner = ?", (session_id, owner)
        )

    def clear_all(self) -> None:
        owner = self._writable_owner()
        self._cache.clear()
        self._db.execute("DELETE FROM conversations WHERE owner = ?", (owner,))

    def list_all(self, *, with_dashboards: bool = False) -> list[dict[str, Any]]:
        """Conversations that have events, oldest first.

        ``with_dashboards`` also lists sessions that have only a dashboard.
        """
        where, params = self._owner_clause()
        has_content = "json_array_length(data, '$.events') > 0"
        if with_dashboards:
            has_content += (
                " OR coalesce(json_extract(data, '$.dashboard'), '{}') NOT IN ('{}', '[]', '')"
            )
        rows = self._db.query(
            "SELECT id, owner, title, "
            "(SELECT count(*) FROM json_each(data, '$.events') "
            " WHERE json_extract(value, '$.event') = 'user_message') AS message_count "
            f"FROM conversations WHERE {where} "
            f"AND ({has_content}) ORDER BY created_at, id",
            params,
        )
        return [
            {
                "session_id": r["id"],
                "owner": r["owner"],
                "title": r["title"] or "Untitled",
                "message_count": r["message_count"],
            }
            for r in rows
        ]


class _ItemStore(_OwnedStore):
    """Rows of ``{"id": ..., **data}`` in one table."""

    _table = ""

    def _rows(self, extra: str = "", params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
        where, owner_params = self._owner_clause()
        rows = self._db.query(
            f"SELECT id, owner, data FROM {self._table} WHERE {where} {extra} ORDER BY id",
            owner_params + params,
        )
        return [{"id": r["id"], **json.loads(r["data"]), "owner": r["owner"]} for r in rows]

    def list_all(self) -> list[dict[str, Any]]:
        return self._rows()

    def get(self, item_id: int) -> dict[str, Any] | None:
        rows = self._rows("AND id = ?", (item_id,))
        return rows[0] if rows else None

    def _insert(self, data: dict[str, Any]) -> dict[str, Any]:
        owner = self._writable_owner()
        now = _now()
        cursor = self._db.execute(
            f"INSERT INTO {self._table} (owner, title, data, created_at, updated_at) "
            "VALUES (?, ?, ?, ?, ?)",
            (owner, str(data.get("name") or ""), _dumps(data), now, now),
        )
        return {"id": cursor.lastrowid, **data, "owner": owner}

    def delete(self, item_id: int) -> None:
        owner = self._writable_owner()
        self._db.execute(f"DELETE FROM {self._table} WHERE id = ? AND owner = ?", (item_id, owner))

    def clear(self) -> None:
        owner = self._writable_owner()
        self._db.execute(f"DELETE FROM {self._table} WHERE owner = ?", (owner,))


class BookmarkStore(_ItemStore):
    """Bookmarked queries: ``{"id", "sql", "tool", "name", "owner"}``."""

    _table = "bookmarks"

    def add(self, sql: str, tool: str = "run_sql", name: str = "") -> dict[str, Any]:
        self._writable_owner()
        for b in self.list_all():
            if b["sql"] == sql:
                return b
        return self._insert({"sql": sql, "tool": tool, "name": name})


class ReportStore(_ItemStore):
    """Saved reports: ``{"id", "sql", "tool", "name", "plotly_spec"?, "owner"}``."""

    _table = "reports"

    def add(
        self,
        sql: str,
        tool: str = "run_sql",
        name: str = "",
        plotly_spec: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        data: dict[str, Any] = {"sql": sql, "tool": tool, "name": name}
        if plotly_spec is not None:
            data["plotly_spec"] = plotly_spec
        return self._insert(data)

    def update(self, report_id: int, fields: dict[str, Any]) -> dict[str, Any] | None:
        owner = self._writable_owner()
        report = self.get(report_id)
        if report is None or report["owner"] != owner:
            return None
        data = {k: v for k, v in report.items() if k not in ("id", "owner")}
        for key in ("sql", "name", "plotly_spec"):
            if key in fields:
                data[key] = fields[key]
        self._db.execute(
            "UPDATE reports SET title = ?, data = ?, updated_at = ? WHERE id = ? AND owner = ?",
            (str(data.get("name") or ""), _dumps(data), _now(), report_id, owner),
        )
        return {"id": report_id, **data, "owner": owner}


def _empty_dashboard() -> dict[str, Any]:
    return {"items": [], "columns": 0, "filters": [], "title": ""}


class DashboardStore(_OwnedStore):
    """One dashboard per owner: ``{"items", "columns", "filters", "title"}``."""

    def __init__(self, db: ProjectDB, owner: str) -> None:
        super().__init__(db, owner)

    def get_all(self) -> dict[str, Any]:
        rows = self._db.query("SELECT data FROM dashboards WHERE owner = ?", (self.owner,))
        if not rows:
            return _empty_dashboard()
        data = json.loads(rows[0]["data"])
        return {
            "items": list(data.get("items", [])),
            "columns": data.get("columns", 0),
            "filters": list(data.get("filters", [])),
            "title": data.get("title", "") or "",
        }

    def save_all(
        self,
        items: list[dict[str, Any]],
        columns: int | None = None,
        filters: list[dict[str, Any]] | None = None,
        title: str | None = None,
    ) -> dict[str, Any]:
        owner = self._writable_owner()
        current = self.get_all()
        next_id = max((item.get("id", 0) for item in current["items"]), default=0) + 1
        for item in items:
            if "id" not in item:
                item["id"] = next_id
                next_id += 1
        data = {
            "items": items,
            "columns": current["columns"] if columns is None else columns,
            "filters": current["filters"] if filters is None else filters,
            "title": current["title"] if title is None else title,
        }
        _upsert_dashboard(self._db, owner, data)
        return self.get_all()

    def clear(self) -> None:
        owner = self._writable_owner()
        self._db.execute("DELETE FROM dashboards WHERE owner = ?", (owner,))


def _upsert_dashboard(db: ProjectDB, owner: str, data: dict[str, Any]) -> None:
    now = _now()
    db.execute(
        "INSERT INTO dashboards (owner, title, data, created_at, updated_at) "
        "VALUES (?, ?, ?, ?, ?) ON CONFLICT (owner) DO UPDATE SET "
        "title = excluded.title, data = excluded.data, updated_at = excluded.updated_at",
        (owner, str(data.get("title") or ""), _dumps(data), now, now),
    )


class TemplateStore(_OwnedStore):
    """Dashboard templates, unique by name per owner.

    Rows hold the template dict as saved; validation and normalization stay
    in :mod:`datasight.dashboard_template`.
    """

    def list_all(self) -> list[dict[str, Any]]:
        """Templates as ``{**template, "name", "owner"}``, by name then owner."""
        where, params = self._owner_clause()
        rows = self._db.query(
            f"SELECT owner, name, data FROM templates WHERE {where} ORDER BY name, owner",
            params,
        )
        return [{**json.loads(r["data"]), "name": r["name"], "owner": r["owner"]} for r in rows]

    def get(self, name: str) -> dict[str, Any] | None:
        where, params = self._owner_clause()
        rows = self._db.query(
            f"SELECT data FROM templates WHERE {where} AND name = ? ORDER BY id LIMIT 1",
            params + (name,),
        )
        return json.loads(rows[0]["data"]) if rows else None

    def put(self, name: str, data: dict[str, Any], *, overwrite: bool = False) -> bool:
        """Save ``data`` as template ``name``. False if it exists and not ``overwrite``."""
        owner = self._writable_owner()
        on_conflict = (
            "DO UPDATE SET title = excluded.title, data = excluded.data, "
            "updated_at = excluded.updated_at"
            if overwrite
            else "DO NOTHING"
        )
        now = _now()
        cursor = self._db.execute(
            "INSERT INTO templates (owner, name, title, data, created_at, updated_at) "
            f"VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT (owner, name) {on_conflict}",
            (owner, name, str(data.get("description") or ""), _dumps(data), now, now),
        )
        return cursor.rowcount > 0

    def delete(self, name: str) -> bool:
        owner = self._writable_owner()
        cursor = self._db.execute(
            "DELETE FROM templates WHERE owner = ? AND name = ?", (owner, name)
        )
        return cursor.rowcount > 0


class QueryLogStore(_OwnedStore):
    """Query log entries: one per SQL run, plus one ``type: "cost"`` entry per turn."""

    def add(self, entry: dict[str, Any]) -> None:
        owner = self._writable_owner()
        self._db.execute(
            "INSERT INTO query_log (owner, type, session_id, data, created_at) "
            "VALUES (?, ?, ?, ?, ?)",
            (
                owner,
                str(entry.get("type") or "sql"),
                str(entry.get("session_id") or ""),
                _dumps(entry),
                str(entry.get("timestamp") or _now()),
            ),
        )

    def recent(self, n: int = 50) -> list[dict[str, Any]]:
        """The last ``n`` entries, oldest first."""
        where, params = self._owner_clause()
        rows = self._db.query(
            f"SELECT data FROM (SELECT id, data FROM query_log WHERE {where} "
            "ORDER BY id DESC LIMIT ?) ORDER BY id",
            params + (n,),
        )
        return [json.loads(r["data"]) for r in rows]


# ---------------------------------------------------------------------------
# Opening a project's store, and migrating JSON files
# ---------------------------------------------------------------------------


def db_path(project_dir: str | Path) -> Path:
    return Path(project_dir) / ".datasight" / DB_NAME


_LEGACY_FILES = ("bookmarks.json", "reports.json", "dashboard.json", "query_log.jsonl")
_LEGACY_DIRS = ("conversations", "templates")


def _legacy_sources(datasight_dir: Path) -> list[Path]:
    """Legacy files, and directories holding legacy JSON files, if present."""
    found = [datasight_dir / name for name in _LEGACY_FILES if (datasight_dir / name).is_file()]
    for name in _LEGACY_DIRS:
        path = datasight_dir / name
        if path.is_dir() and any(path.glob("*.json")):
            found.append(path)
    return found


def has_legacy_json(project_dir: str | Path) -> bool:
    return bool(_legacy_sources(Path(project_dir) / ".datasight"))


def open_project_db(project_dir: str | Path, *, read_only: bool = False) -> ProjectDB:
    """Open ``datasight.db``.

    A project that still has JSON files from an earlier datasight and no
    database is an error: ``datasight migrate`` must import them first, so the
    user chooses the owner and nothing writes to the project unasked.

    With ``read_only``, an existing database is opened without writing to it,
    and a project with no database gets an empty in-memory store instead of a
    new file.
    """
    if not db_path(project_dir).exists() and has_legacy_json(project_dir):
        msg = (
            f"{project_dir} has user content in JSON files from an earlier datasight. "
            f"Run 'datasight migrate --project-dir {project_dir}' to import it "
            "(add '--owner <user>' to assign it to someone other than you)."
        )
        raise StoreError(msg)
    if read_only:
        if not db_path(project_dir).exists():
            return ProjectDB(":memory:")
        return ProjectDB(db_path(project_dir), read_only=True)
    return ProjectDB(db_path(project_dir))


@dataclass
class MigrationReport:
    counts: dict[str, int] = field(default_factory=dict)
    bad_files: list[tuple[Path, str]] = field(default_factory=list)
    already_migrated: bool = False
    dry_run: bool = False

    def summary(self) -> str:
        return ", ".join(f"{n} {kind}" for kind, n in self.counts.items())


def _read_json(path: Path, expected: type, bad: list[tuple[Path, str]]) -> Any:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as e:
        bad.append((path, str(e)))
        return None
    if not isinstance(data, expected):
        bad.append((path, f"expected a JSON {expected.__name__}"))
        return None
    return data


def _read_json_dir(
    directory: Path, bad: list[tuple[Path, str]]
) -> list[tuple[str, dict[str, Any], Path]]:
    """``(file stem, object, path)`` for each readable ``*.json`` in ``directory``.

    The stem is the record's key: a session ID or a template name, both
    validated when the file was written.
    """
    found = []
    if directory.is_dir():
        for path in sorted(directory.glob("*.json")):
            data = _read_json(path, dict, bad)
            if data is not None:
                found.append((path.stem, data, path))
    return found


def _read_query_log(path: Path, bad: list[tuple[Path, str]]) -> list[dict[str, Any]]:
    """Entries of a ``query_log.jsonl``, skipping lines that aren't JSON objects."""
    if not path.is_file():
        return []
    try:
        text = path.read_text(encoding="utf-8", errors="replace")
    except OSError as e:
        bad.append((path, str(e)))
        return []
    entries = []
    for line in text.splitlines():
        try:
            entry = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(entry, dict):
            entries.append(entry)
    return entries


def _read_item_list(path: Path, bad: list[tuple[Path, str]]) -> list[dict[str, Any]] | None:
    """A bookmarks or reports list, or None (reported in ``bad``) if unusable."""
    items = _read_json(path, list, bad)
    if items is None:
        return None
    if not all(isinstance(i, dict) for i in items):
        bad.append((path, "expected a JSON list of objects"))
        return None
    # Rows keep their IDs, which SQLite stores as unique integers.
    ids = [i["id"] for i in items if i.get("id") is not None]
    if not all(isinstance(i, int) and not isinstance(i, bool) for i in ids):
        bad.append((path, "expected integer IDs"))
        return None
    if len(ids) != len(set(ids)):
        bad.append((path, "duplicate IDs"))
        return None
    return items


def migrate_legacy_json(
    project_dir: str | Path,
    *,
    owner: str,
    dry_run: bool = False,
    skip_bad: bool = False,
) -> MigrationReport:
    """Import ``.datasight/`` JSON files into ``datasight.db`` under ``owner``.

    All rows are written to a temporary database in one transaction, which is
    then renamed into place. Existing IDs are kept. Imported files move to
    ``.datasight/legacy-json/``; unreadable files are reported and left where
    they are. Raises :class:`StoreError` on unreadable files unless
    ``skip_bad`` is set, and does nothing if ``datasight.db`` already exists.
    """
    datasight_dir = Path(project_dir) / ".datasight"
    target = datasight_dir / DB_NAME
    if target.exists():
        return MigrationReport(already_migrated=True, dry_run=dry_run)

    bad: list[tuple[Path, str]] = []
    conversations = _read_json_dir(datasight_dir / "conversations", bad)

    def read_list(name: str) -> list[dict[str, Any]] | None:
        path = datasight_dir / name
        return _read_item_list(path, bad) if path.is_file() else None

    bookmarks = read_list("bookmarks.json")
    reports = read_list("reports.json")
    dashboard_path = datasight_dir / "dashboard.json"
    dashboard = _read_json(dashboard_path, dict, bad) if dashboard_path.is_file() else None

    templates = _read_json_dir(datasight_dir / "templates", bad)
    log_entries = _read_query_log(datasight_dir / "query_log.jsonl", bad)

    report = MigrationReport(
        counts={
            "conversations": len(conversations),
            "bookmarks": len(bookmarks or []),
            "reports": len(reports or []),
            "dashboards": 1 if dashboard is not None else 0,
            "templates": len(templates),
            "query log entries": len(log_entries),
        },
        bad_files=bad,
        dry_run=dry_run,
    )
    if bad and not skip_bad:
        listed = "; ".join(f"{p}: {e}" for p, e in bad)
        msg = f"Unreadable files, nothing migrated (pass --skip-bad to leave them): {listed}"
        raise StoreError(msg)
    if dry_run:
        return report

    if not _write_new_db(
        datasight_dir,
        owner,
        conversations,
        bookmarks or [],
        reports or [],
        dashboard,
        templates,
        log_entries,
    ):
        return MigrationReport(already_migrated=True, dry_run=dry_run)

    _move_to_legacy(
        datasight_dir,
        {
            "conversations": [path for _, _, path in conversations],
            "templates": [path for _, _, path in templates],
        },
        bad,
    )
    return report


def _write_new_db(
    datasight_dir: Path,
    owner: str,
    conversations: list[tuple[str, dict[str, Any], Path]],
    bookmarks: list[dict[str, Any]],
    reports: list[dict[str, Any]],
    dashboard: dict[str, Any] | None,
    templates: list[tuple[str, dict[str, Any], Path]],
    log_entries: list[dict[str, Any]],
) -> bool:
    """Write all rows to a temporary database in one transaction, then publish it.

    Returns False, publishing nothing, if another migration published first.
    """
    target = datasight_dir / DB_NAME
    datasight_dir.mkdir(parents=True, exist_ok=True)  # a project may have none yet
    fd, tmp_name = tempfile.mkstemp(prefix=DB_NAME + ".", suffix=".tmp", dir=datasight_dir)
    os.close(fd)
    tmp = Path(tmp_name)
    # mkstemp makes the file 0600; give it the directory's read/write bits
    # (0755 -> 0644, a group-shared 0775 -> 0664) so other users can open it.
    # SQLite gives the -wal and -shm files the same mode.
    tmp.chmod(stat.S_IMODE(datasight_dir.stat().st_mode) & 0o666)
    now = _now()
    db = ProjectDB(tmp)
    try:
        with db._lock, db._conn as conn:
            for session_id, data, path in conversations:
                stamp = datetime.fromtimestamp(path.stat().st_mtime, timezone.utc).isoformat()
                conn.execute(
                    "INSERT INTO conversations VALUES (?, ?, ?, ?, ?, ?)",
                    (session_id, owner, str(data.get("title") or ""), _dumps(data), stamp, stamp),
                )
            for table, items in (("bookmarks", bookmarks), ("reports", reports)):
                for item in items:
                    data = {k: v for k, v in item.items() if k != "id"}
                    conn.execute(
                        f"INSERT INTO {table} (id, owner, title, data, created_at, updated_at) "
                        "VALUES (?, ?, ?, ?, ?, ?)",
                        (
                            item.get("id"),
                            owner,
                            str(data.get("name") or ""),
                            _dumps(data),
                            now,
                            now,
                        ),
                    )
            if dashboard is not None:
                data = {**_empty_dashboard(), **dashboard}
                conn.execute(
                    "INSERT INTO dashboards VALUES (?, ?, ?, ?, ?)",
                    (owner, str(data.get("title") or ""), _dumps(data), now, now),
                )
            for name, data, path in templates:
                stamp = datetime.fromtimestamp(path.stat().st_mtime, timezone.utc).isoformat()
                conn.execute(
                    "INSERT INTO templates (owner, name, title, data, created_at, updated_at) "
                    "VALUES (?, ?, ?, ?, ?, ?)",
                    (owner, name, str(data.get("description") or ""), _dumps(data), stamp, stamp),
                )
            conn.executemany(
                "INSERT INTO query_log (owner, type, session_id, data, created_at) "
                "VALUES (?, ?, ?, ?, ?)",
                [
                    (
                        owner,
                        str(entry.get("type") or "sql"),
                        str(entry.get("session_id") or ""),
                        _dumps(entry),
                        str(entry.get("timestamp") or now),
                    )
                    for entry in log_entries
                ],
            )
        db.close()
        # A hard link publishes atomically and, unlike a rename, never replaces.
        os.link(tmp, target)
        return True
    except FileExistsError:
        return False
    finally:
        db.close()
        for path in (tmp, Path(f"{tmp}-wal"), Path(f"{tmp}-shm")):
            path.unlink(missing_ok=True)


def _move_to_legacy(
    datasight_dir: Path, imported: dict[str, list[Path]], bad: list[tuple[Path, str]]
) -> None:
    """Move imported files into ``legacy-json/``, leaving unreadable ones in place.

    ``imported`` maps a legacy directory name to the files read from it.
    """
    bad_paths = {p for p, _ in bad}
    legacy = datasight_dir / LEGACY_DIR_NAME
    legacy.mkdir(exist_ok=True)
    for dir_name, paths in imported.items():
        for path in paths:
            (legacy / dir_name).mkdir(exist_ok=True)
            shutil.move(path, legacy / dir_name / path.name)
    for name in _LEGACY_FILES:
        path = datasight_dir / name
        if path.is_file() and path not in bad_paths:
            shutil.move(path, legacy / name)
