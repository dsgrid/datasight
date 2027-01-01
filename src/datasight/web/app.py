"""
FastAPI web application for datasight.

Provides a chat UI that streams LLM responses via SSE, with a sidebar
showing database tables and example queries. Supports Anthropic and
Ollama LLM backends via a common abstraction layer.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import re
import sqlite3
import time
import uuid
import weakref
from collections import OrderedDict
from pathlib import Path
from collections.abc import AsyncGenerator, Callable
from typing import Any, AsyncIterator

import anyio
import pandas as pd
from contextlib import aclosing, asynccontextmanager

from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.responses import (
    FileResponse,
    HTMLResponse,
    JSONResponse,
    PlainTextResponse,
    StreamingResponse,
)
from fastapi.staticfiles import StaticFiles
from loguru import logger

from datasight.agent import (
    MAX_MAP_LAYERS,
    TextDelta,
    ToolCalls,
    TurnEnd,
    csv_preview,
    run_agent_turn,
    df_to_html_table,
    execute_tool,
    normalize_map_input,
)
from datasight.chart import item_queries
from datasight.config import (
    create_sql_runner_from_settings,
    format_example_queries,
    load_example_queries,
    load_measure_overrides,
    load_schema_config,
    load_schema_description,
    load_time_series_config,
)
import yaml
from datasight.data_profile import (
    build_dataset_overview,
    build_dimension_overview,
    build_measure_overview,
    find_table_info,
    build_time_series_quality,
    format_measure_overrides_yaml,
    format_measure_prompt_context,
    format_time_series_prompt_context,
    build_prompt_recipes,
    build_quality_overview,
    build_trend_overview,
)
from datasight.compare import compare_results
from datasight.events import EventType
from datasight.cost import build_cost_data, log_query_cost
from datasight.exceptions import (
    ConfigurationError,
    InvalidSessionIdError,
    LLMError,
    ProjectError,
)
from datasight.llm import (
    SUPPORTED_PROVIDERS,
    DEFAULT_MAX_OUTPUT_TOKENS,
    REASONING_BLOCK_TYPES,
    LLMClient,
    TextBlock,
    ToolUseBlock,
    create_llm_client,
    drop_blocks,
)
from datasight.prompts import WEB_TOOLS, build_system_prompt
from datasight.query_log import QueryLogger
from datasight.recent_projects import (
    add_recent_project,
    get_project_name,
    load_recent_projects,
    remove_recent_project,
    validate_project_dir,
)
from datasight.explore import (
    add_files_to_connection,
    browse_directory,
    save_ephemeral_as_project,
    scan_directory_for_data_files,
)
from datasight.generate import (
    build_generation_context,
    parse_generation_response,
    sample_enum_columns,
    sample_timestamp_columns,
)
from datasight.exceptions import ConnectionError as DatasightConnectionError
from datasight.runner import CachingSqlRunner, SqlRunner, uncached_read_only
from datasight.schema import filter_tables, format_schema_context, introspect_schema
from datasight.schema_links import resolve_schema_description_links
from dotenv import load_dotenv

from datasight.settings import (
    Settings,
    capture_original_env,
    env_with_dotenv,
    load_global_env,
    restore_original_env,
)
from datasight.grounding import (
    build_enum_values_sync,
    check_grounding_drift,
)
from datasight.grounding_repair import (
    read_snapshot,
    repair_grounding,
    write_repair_atomic,
    write_snapshot,
)
from datasight.user_store import (
    BookmarkStore,
    ConversationStore,
    DashboardStore,
    NotOwnerError,
    ProjectDB,
    QueryLogStore,
    ReportStore,
    StoreError,
    _empty_dashboard,
    db_path as user_db_path,
    open_project_db,
    sanitize_non_finite,
)
from datasight.web.throttle import TurnLimiter, TurnRefused
from datasight.web.hosted import (
    alb_arn,
    current_user,
    identity_middleware,
    in_catalog,
    is_hosted,
    local_user,
    project_catalog,
    request_user,
)
from datasight.sql_validation import (
    build_measure_rule_map,
    build_schema_map,
    is_read_only_query,
    validate_sql,
)
from datasight.tidy import _detect_period_groups, analyze_tidy_patterns
from datasight.tidy_llm import propose_reshapes
from datasight.tidy_review import (
    SourceDisposition,
    _parse_proposal,
    apply_proposal,
    update_measures_yaml_for_apply,
    update_schema_yaml_for_apply,
    validate_against_schema,
)

# ---------------------------------------------------------------------------
# App setup
# ---------------------------------------------------------------------------


@asynccontextmanager
async def lifespan(application: FastAPI):  # noqa: ARG001
    await _startup()
    yield


class SafeJSONResponse(JSONResponse):
    def render(self, content: Any) -> bytes:
        return json.dumps(
            sanitize_non_finite(content),
            ensure_ascii=False,
            allow_nan=False,
            indent=None,
            separators=(",", ":"),
        ).encode("utf-8")


app = FastAPI(
    title="datasight",
    lifespan=lifespan,
    default_response_class=SafeJSONResponse,
)

_BASE_DIR = Path(__file__).resolve().parent
_INDEX_HTML = _BASE_DIR / "templates" / "index.html"
_STATIC_DIR = _BASE_DIR / "static"

app.mount("/static", StaticFiles(directory=_STATIC_DIR), name="static")
app.middleware("http")(identity_middleware)


@app.exception_handler(NotOwnerError)
async def _not_yours(request: Request, exc: NotOwnerError) -> JSONResponse:
    """Another user's content: answer as if it doesn't exist."""
    return JSONResponse({"error": str(exc)}, status_code=404)


@app.exception_handler(InvalidSessionIdError)
async def _bad_session_id(request: Request, exc: InvalidSessionIdError) -> JSONResponse:
    return JSONResponse({"error": "Invalid session ID"}, status_code=400)


# ---------------------------------------------------------------------------
# Session ID validation
# ---------------------------------------------------------------------------


_SESSION_ID_RE = re.compile(r"^[a-zA-Z0-9_-]+$")


def validate_session_id(session_id: str) -> str:
    """Validate session_id to prevent path traversal.

    Raises
    ------
    InvalidSessionIdError:
        If the session ID contains invalid characters or is too long.
    """
    if not _SESSION_ID_RE.match(session_id) or len(session_id) > 128:
        msg = f"Invalid session_id: {session_id!r}"
        raise InvalidSessionIdError(msg)
    return session_id


_DASHBOARD_FILTER_COLUMN_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_DASHBOARD_FILTER_OPS = {"eq", "neq", "gt", "gte", "lt", "lte", "contains", "in"}


def _quote_dashboard_filter_identifier(identifier: str) -> str:
    """Quote a dashboard result-column filter identifier.

    Dashboard filters are applied to a wrapped query result, so we intentionally
    support only simple result column names here.
    """
    if not _DASHBOARD_FILTER_COLUMN_RE.match(identifier):
        msg = f"Invalid dashboard filter column: {identifier!r}"
        raise ValueError(msg)
    return f'"{identifier}"'


def _dashboard_filter_literal(value: Any) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, int | float):
        return str(value)
    escaped = str(value).replace("'", "''")
    return f"'{escaped}'"


def _build_dashboard_filter_condition(filter_data: dict[str, Any]) -> str | None:
    if filter_data.get("enabled") is False:
        return None
    column = str(filter_data.get("column") or "").strip()
    if not column:
        return None
    op = str(filter_data.get("operator") or "eq").strip().lower()
    if op not in _DASHBOARD_FILTER_OPS:
        msg = f"Unsupported dashboard filter operator: {op}"
        raise ValueError(msg)

    quoted_column = _quote_dashboard_filter_identifier(column)
    value = filter_data.get("value")

    if op == "in":
        values = value if isinstance(value, list) else [value]
        values = [v for v in values if v is not None and str(v) != ""]
        if not values:
            return None
        return f"{quoted_column} IN ({', '.join(_dashboard_filter_literal(v) for v in values)})"
    if value is None or str(value) == "":
        return None
    if op == "contains":
        escaped = str(value).lower().replace("'", "''")
        return f"LOWER(CAST({quoted_column} AS TEXT)) LIKE '%{escaped}%'"

    sql_op = {
        "eq": "=",
        "neq": "!=",
        "gt": ">",
        "gte": ">=",
        "lt": "<",
        "lte": "<=",
    }[op]
    return f"{quoted_column} {sql_op} {_dashboard_filter_literal(value)}"


def _apply_dashboard_filters(sql: str, filters: list[dict[str, Any]]) -> str:
    conditions = [
        condition
        for item in filters
        if (condition := _build_dashboard_filter_condition(item)) is not None
    ]
    if not conditions:
        return sql
    return (
        "SELECT *\n"
        "FROM (\n"
        f"{sql}\n"
        ") AS datasight_dashboard_source\n"
        f"WHERE {' AND '.join(conditions)}"
    )


def _normalize_dashboard_filter_values(values: list[Any], limit: int) -> list[Any]:
    result: list[Any] = []
    seen: set[str] = set()
    for value in values:
        if value is None:
            continue
        try:
            if pd.isna(value):
                continue
        except (TypeError, ValueError):
            pass
        if hasattr(value, "item"):
            value = value.item()
        key = str(value)
        if key in seen:
            continue
        seen.add(key)
        result.append(value)
        if len(result) >= limit:
            break
    return result


# ---------------------------------------------------------------------------
# Application State
# ---------------------------------------------------------------------------


class _UserStores:
    """One user's stores in the loaded project."""

    def __init__(self, db: ProjectDB, owner: str, query_log_path: str | None) -> None:
        self.db = db
        self.conversations = ConversationStore(db, owner)
        self.bookmarks = BookmarkStore(db, owner)
        self.dashboard = DashboardStore(db, owner)
        self.reports = ReportStore(db, owner)
        self.query_logger = (
            QueryLogger(path=query_log_path)
            if query_log_path
            else QueryLogger(store=QueryLogStore(db, owner))
        )


class AppState:
    """Runtime state for the datasight web application."""

    def __init__(self, user: str | None = None) -> None:
        # The user this state belongs to; owner of the content it writes.
        self.user: str = user or local_user()
        # Project resources (runner, db, schema, LLM client) loaded once and
        # shared between users' states in hosted mode: never closed from here.
        self.shared: bool = False
        # Project environment (os.environ merged with the project's .env).
        self.env: dict[str, str] = {}
        self.settings: Settings | None = None
        self.llm_client: LLMClient | None = None
        self.sql_runner: SqlRunner | None = None
        self.system_prompt: str = ""
        self.model: str = "claude-haiku-5-5"
        self.llm_provider: str = "anthropic"
        # Second-opinion model for "Ask another model"; None when not configured.
        self.second_opinion_client: LLMClient | None = None
        self.second_opinion_model: str = ""
        self.second_opinion_provider: str = ""
        self.db: ProjectDB | None = None
        # The user's stores, so every read and write is scoped to self.user.
        self._user_stores: dict[str, _UserStores] = {}
        # QUERY_LOG_PATH: one JSONL file for all users, local mode only.
        self.query_log_path: str | None = None
        self.schema_info: list[dict[str, Any]] = []
        self.example_queries_list: list[dict[str, str]] = []
        self.confirm_sql: bool = False
        self.explain_sql: bool = False
        self.clarify_sql: bool = True
        self.show_cost: bool = True
        self.show_provenance: bool = False
        self.street_basemap: bool = False
        self.schema_text: str = ""
        self.schema_map: dict[str, set[str]] = {}
        self.measure_rules: dict[tuple[str, str], Any] = {}
        self.sql_dialect: str = "duckdb"
        self.project_dir: str | None = None
        self.project_loaded: bool = False
        self.pending_confirms: dict[str, dict[str, Any]] = {}
        self._response_cache: OrderedDict[str, dict[str, Any]] = OrderedDict()
        self._response_cache_max = 100
        self._insight_cache: dict[str, Any] = {}
        self._max_history_pairs = 10
        self.max_cost_usd_per_turn: float | None = 1.0
        # MAX_OUTPUT_TOKENS; None means the provider's default.
        self.output_token_limit: int | None = None
        # Lock for state-level mutations (project load, settings changes)
        self.state_lock = asyncio.Lock()
        # Ephemeral explore session state
        self.is_ephemeral: bool = False
        self.ephemeral_tables_info: list[dict[str, Any]] = []
        self.time_series_configs: list[dict[str, Any]] = []
        # Snapshot of the schema captured immediately before the most recent
        # tidy_apply. Consumed by /api/tidy/grounding/repair so the LLM
        # repair prompt can show both shapes; cleared on project change.
        self.pre_tidy_schema: dict[str, set[str]] | None = None

    def clear_project(self) -> None:
        """Clear project-specific state."""
        if not self.shared and self.sql_runner and hasattr(self.sql_runner, "close"):
            try:
                self.sql_runner.close()
            except Exception:
                pass
        self.shared = False
        self.env = {}
        self.settings = None
        self.sql_runner = None
        self.schema_info = []
        self.example_queries_list = []
        self.schema_text = ""
        self.schema_map = {}
        self.measure_rules = {}
        self.system_prompt = ""
        self.project_dir = None
        self.project_loaded = False
        # Reset LLM state to force reinitialization on next project load
        self.llm_client = None
        self.model = ""
        self.llm_provider = ""
        self.second_opinion_client = None
        self.second_opinion_model = ""
        self.second_opinion_provider = ""
        # Don't close: a chat turn may still be saving through it in a thread.
        # The connection closes when the last reference goes away.
        self.db = None
        self._user_stores = {}
        self.query_log_path = None
        # New objects rather than clear(): the insight cache may be shared.
        self._response_cache = OrderedDict()
        self._insight_cache = {}
        self.time_series_configs = []
        # Reset ephemeral state
        self.is_ephemeral = False
        self.ephemeral_tables_info = []
        self._ephemeral_messages = {}
        self.pre_tidy_schema = None

    def _stores(self) -> _UserStores | None:
        """The current user's stores, or None with no project (or an explore session)."""
        db = self.db
        if db is None:
            return None
        owner = self.user
        stores = self._user_stores.get(owner)
        if stores is None or stores.db is not db:
            stores = self._user_stores[owner] = _UserStores(db, owner, self.query_log_path)
        return stores

    @property
    def conversations(self) -> ConversationStore | None:
        stores = self._stores()
        return stores.conversations if stores else None

    @property
    def bookmarks(self) -> BookmarkStore | None:
        stores = self._stores()
        return stores.bookmarks if stores else None

    @property
    def dashboard(self) -> DashboardStore | None:
        stores = self._stores()
        return stores.dashboard if stores else None

    @property
    def reports(self) -> ReportStore | None:
        stores = self._stores()
        return stores.reports if stores else None

    @property
    def query_logger(self) -> QueryLogger | None:
        stores = self._stores()
        return stores.query_logger if stores else None

    def rebuild_system_prompt(self, *, clear_insights: bool = True) -> None:
        """Rebuild the system prompt after settings change.

        ``clear_insights=False`` keeps the insight cache, which doesn't depend
        on the prompt toggles (and in hosted mode is shared with other users).
        """
        self.system_prompt = build_system_prompt(
            self.schema_text,
            mode="web",
            explain_sql=self.explain_sql,
            clarify_sql=self.clarify_sql,
            dialect=self.sql_dialect,
        )
        self._response_cache.clear()
        if clear_insights:
            self._insight_cache = {}  # rebind: in hosted mode the old dict is shared

    def get_insight_cache(self, key: str) -> Any | None:
        """Return cached deterministic UI diagnostics."""
        return self._insight_cache.get(key)

    def put_insight_cache(self, key: str, value: Any) -> None:
        """Store cached deterministic UI diagnostics."""
        self._insight_cache[key] = value

    def clear_insight_cache(self) -> None:
        """Drop cached deterministic UI diagnostics."""
        self._insight_cache = {}  # rebind: in hosted mode the old dict is shared

    def clear_sql_cache(self) -> None:
        """Drop cached SQL results (if the runner is a CachingSqlRunner)."""
        if isinstance(self.sql_runner, CachingSqlRunner):
            self.sql_runner.clear_cache()

    @staticmethod
    def _cache_key(question: str) -> str:
        # Per user: a cached answer replays into the asker's conversation.
        normalized = " ".join(question.lower().split())
        return hashlib.sha256(f"{request_user()}\0{normalized}".encode()).hexdigest()

    def cache_get(self, question: str) -> dict[str, Any] | None:
        key = self._cache_key(question)
        entry = self._response_cache.get(key)
        if entry is not None:
            self._response_cache.move_to_end(key)
        return entry

    def cache_put(self, question: str, data: dict[str, Any]) -> None:
        key = self._cache_key(question)
        self._response_cache[key] = data
        self._response_cache.move_to_end(key)
        while len(self._response_cache) > self._response_cache_max:
            self._response_cache.popitem(last=False)

    def get_session_messages(self, session_id: str) -> list[dict[str, Any]]:
        """Get messages for a session."""
        if self.conversations is not None:
            return self.conversations.get(session_id)["messages"]
        # Ephemeral session — use in-memory message list
        if not hasattr(self, "_ephemeral_messages"):
            self._ephemeral_messages: dict[str, list[dict[str, Any]]] = {}
        return self._ephemeral_messages.setdefault(session_id, [])

    async def save_session(self, session_id: str) -> None:
        """Save session data if conversations store is available (no-op for ephemeral)."""
        if self.conversations is not None:
            await asyncio.to_thread(self.conversations.save, session_id)

    @property
    def max_output_tokens(self) -> int:
        """Output-token budget per LLM call."""
        return self.output_token_limit or DEFAULT_MAX_OUTPUT_TOKENS

    def trim_messages(
        self,
        messages: list[dict[str, Any]],
        max_history_pairs: int | None = None,
    ) -> list[dict[str, Any]]:
        """Keep only recent exchanges to bound input token growth.

        Once there are more than ``limit`` exchanges, the oldest are dropped
        in blocks of ``limit // 2``, so the cut point stays put for several
        turns and the prompt cache keeps matching the history after it.

        Dropping messages changes the context the remaining reasoning blocks
        were written in, and Claude rejects such blocks, so the reasoning
        before the current exchange is removed too (removing all of it is
        allowed). The current exchange's own blocks were written after the
        cut and stay.
        """
        limit = max_history_pairs if max_history_pairs is not None else self._max_history_pairs
        exchange_starts = [
            i
            for i, msg in enumerate(messages)
            if msg["role"] == "user" and isinstance(msg["content"], str)
        ]
        excess = len(exchange_starts) - limit
        if excess <= 0:
            return messages
        step = max(limit // 2, 1)
        dropped = (excess + step - 1) // step * step
        current = exchange_starts[-1]
        cut = exchange_starts[dropped] if dropped < len(exchange_starts) else current
        return [
            *drop_blocks(messages[cut:current], REASONING_BLOCK_TYPES),
            *messages[current:],
        ]


# State of the local user; the only state outside hosted mode.
_state = AppState()
# Hosted mode: one state per user.
# ponytail: never evicted; drop idle users' states if memory matters.
_user_states: dict[str, AppState] = {}
_user_states_lock = asyncio.Lock()
# Monotonic time before which a failed auto-load is not retried.
_auto_load_retry_at = 0.0
_AUTO_LOAD_RETRY_SECONDS = 60
# Chat locks, shared by all users: two users on one unsaved conversation id
# must not run turns at once. Weak, so a lock goes once no turn holds it:
# session ids come from clients, and a kept lock per id would grow without bound.
_session_locks: weakref.WeakValueDictionary[tuple[str, str | None, str], asyncio.Lock] = (
    weakref.WeakValueDictionary()
)


async def get_state(request: Request) -> AppState:
    """Dependency that provides the caller's application state."""
    global _auto_load_retry_at
    if not is_hosted():
        return _state
    user = current_user(request)
    auto_load_project = os.environ.get("DATASIGHT_AUTO_LOAD_PROJECT")

    def settled(state: AppState) -> bool:
        # Without a project, a state is retried when auto-load is due again.
        return (
            state.project_loaded or not auto_load_project or time.monotonic() < _auto_load_retry_at
        )

    state = _user_states.get(user)
    if state is not None and settled(state):
        return state
    # Publish a state only after auto-load, so no request sees it half loaded.
    # ponytail: one lock for every user's first request; per-user locks if logins pile up.
    async with _user_states_lock:
        state = _user_states.get(user)
        if state is not None and settled(state):
            return state
        fresh = AppState(user)
        if auto_load_project and time.monotonic() >= _auto_load_retry_at:
            # Once loaded, this is a cheap copy of the shared project. A failed load
            # waits before the next try, so it doesn't run, under the lock, per user.
            try:
                await load_project(auto_load_project, fresh)
            except Exception:
                _auto_load_retry_at = time.monotonic() + _AUTO_LOAD_RETRY_SECONDS
                logger.exception(f"Failed to auto-load project {auto_load_project}")
        # Keep an unloaded state the user already has rather than a new unloaded one.
        if state is None or fresh.project_loaded:
            _user_states[user] = state = fresh
    return state


# ---------------------------------------------------------------------------
# LLM Client Initialization
# ---------------------------------------------------------------------------


def init_llm_client(state: AppState, settings: Settings | None = None) -> None:
    """Initialize or reinitialize the LLM client from ``settings`` (default: the environment)."""
    settings = settings or Settings.from_env()

    try:
        client = create_llm_client(
            provider=settings.llm.provider,
            api_key=settings.llm.api_key,
            base_url=settings.llm.base_url,
            timeout=settings.llm.timeout,
            model=settings.llm.model,
        )
        # Only update state after successful creation
        state.llm_client = client
        state.model = settings.llm.model
        state.llm_provider = settings.llm.provider
    except (LLMError, ConfigurationError) as e:
        logger.warning(f"Failed to initialize LLM client: {e}")
        # Clear client on failure to prevent stale state
        state.llm_client = None
        state.model = ""
        state.llm_provider = ""


def init_second_opinion_client(state: AppState, settings: Settings | None = None) -> None:
    """Initialize the second-opinion model's client from ``settings`` (default: the environment)."""
    settings = settings or Settings.from_env()
    state.second_opinion_client = None
    state.second_opinion_model = ""
    state.second_opinion_provider = ""
    second = settings.second_opinion_llm
    if second is None:
        return
    try:
        state.second_opinion_client = create_llm_client(
            provider=second.provider,
            api_key=second.api_key,
            base_url=second.base_url,
            timeout=second.timeout,
            model=second.model,
        )
        state.second_opinion_model = second.model
        state.second_opinion_provider = second.provider
    except (LLMError, ConfigurationError) as e:
        logger.warning(f"Failed to initialize the second-opinion LLM client: {e}")


async def _build_project_health(state: AppState) -> dict[str, Any]:  # noqa: C901
    checks: list[dict[str, Any]] = []

    def add_check(name: str, ok: bool, detail: str, category: str, remediation: str) -> None:
        checks.append(
            {
                "name": name,
                "ok": ok,
                "detail": detail,
                "category": category,
                "remediation": remediation if not ok else "",
            }
        )

    project_dir = Path(state.project_dir).resolve() if state.project_dir else None
    env_path = project_dir / ".env" if project_dir else None
    add_check(
        ".env",
        bool(env_path and env_path.exists()),
        str(env_path) if env_path else "No project loaded",
        "project",
        "Create or load a project directory with a .env file.",
    )

    try:
        settings = Settings.from_mapping(
            # Hosted: what was loaded (shared projects aren't reloaded until restart).
            # Local: os.environ holds the .env plus any change made in the LLM settings.
            state.env
            if is_hosted() and state.env
            else env_with_dotenv(
                env_path if env_path and env_path.exists() else None, override=False
            )
        )
        validation_errors = settings.validate()
        add_check(
            "LLM settings",
            not validation_errors,
            "; ".join(validation_errors) if validation_errors else settings.llm.provider,
            "config",
            "Fix missing or invalid LLM environment variables in .env.",
        )
    except Exception as exc:
        settings = None
        add_check("LLM settings", False, str(exc), "config", "Fix the LLM configuration in .env.")

    if project_dir:
        for name in ("schema_description.md", "queries.yaml"):
            path = project_dir / name
            add_check(
                name,
                path.exists(),
                str(path),
                "project",
                f"Add {name} to the project root or regenerate project scaffolding.",
            )

        datasight_dir = project_dir / ".datasight"
        try:
            datasight_dir.mkdir(parents=True, exist_ok=True)
            probe = datasight_dir / ".health-write-test"
            probe.write_text("ok", encoding="utf-8")
            probe.unlink()
            add_check(".datasight writable", True, str(datasight_dir), "project", "")
        except OSError as exc:
            add_check(
                ".datasight writable",
                False,
                f"{datasight_dir}: {exc}",
                "project",
                "Fix permissions on the project directory so datasight can write local state.",
            )
    else:
        add_check(
            "schema_description.md",
            False,
            "No project loaded",
            "project",
            "Load a project first, then add schema_description.md if you want richer context.",
        )
        add_check(
            "queries.yaml",
            False,
            "No project loaded",
            "project",
            "Load a project first, then add queries.yaml for example queries.",
        )
        add_check(
            ".datasight writable",
            False,
            "No project loaded",
            "project",
            "Load a project first so datasight can create its local state directory.",
        )

    if settings is not None:
        db_detail = settings.database.mode
        db_ok = True
        if settings.database.mode in ("duckdb", "sqlite"):
            db_path = settings.database.path
            if db_path and not os.path.isabs(db_path) and project_dir:
                db_path = str(project_dir / db_path)
            db_ok = bool(db_path) and os.path.exists(db_path)
            db_detail = str(db_path)
        elif settings.database.mode == "postgres":
            db_ok = bool(
                settings.database.postgres_url
                or (
                    settings.database.postgres_database
                    and settings.database.postgres_user
                    and settings.database.postgres_host
                )
            )
            db_detail = settings.database.postgres_url or (
                f"{settings.database.postgres_user}@{settings.database.postgres_host}:"
                f"{settings.database.postgres_port}/{settings.database.postgres_database}"
            )
        elif settings.database.mode == "flightsql":
            db_ok = bool(settings.database.flight_uri)
            db_detail = settings.database.flight_uri
        elif settings.database.mode == "spark":
            db_ok = bool(settings.database.spark_remote)
            db_detail = settings.database.spark_remote
        add_check(
            "Database config",
            db_ok,
            db_detail or settings.database.mode,
            "config",
            "Fix the database connection settings in .env.",
        )
    else:
        add_check(
            "Database config",
            False,
            "Settings unavailable",
            "config",
            "Load valid settings from .env.",
        )

    if state.sql_runner is not None:
        try:
            await state.sql_runner.run_sql("SELECT 1 AS ok")
            add_check("Database connectivity", True, "SELECT 1", "connectivity", "")
        except Exception as exc:
            add_check(
                "Database connectivity",
                False,
                str(exc),
                "connectivity",
                "Verify the database is reachable and the configured credentials are valid.",
            )
    else:
        add_check(
            "Database connectivity",
            False,
            "No database connection",
            "connectivity",
            "Load a project or fix the database config so datasight can open a connection.",
        )

    config_failures = sum(
        1 for check in checks if not check["ok"] and check["category"] == "config"
    )
    connectivity_failures = sum(
        1 for check in checks if not check["ok"] and check["category"] == "connectivity"
    )
    project_failures = sum(
        1 for check in checks if not check["ok"] and check["category"] == "project"
    )

    # Surface the configured backend identity at the top level so the UI
    # can render compact "Project / DB / LLM" rows without parsing strings
    # out of individual check details.
    db_mode = settings.database.mode if settings is not None else None
    db_target = next(
        (c["detail"] for c in checks if c["name"] == "Database config" and c["ok"]),
        None,
    )
    llm_provider = settings.llm.provider if settings is not None else None

    return {
        "project_loaded": state.project_loaded,
        "project_dir": state.project_dir,
        "db_mode": db_mode,
        "db_target": db_target,
        "llm_provider": llm_provider,
        "checks": checks,
        "summary": {
            "ok_count": sum(1 for check in checks if check["ok"]),
            "fail_count": sum(1 for check in checks if not check["ok"]),
            "config_failures": config_failures,
            "connectivity_failures": connectivity_failures,
            "project_failures": project_failures,
        },
    }


async def _get_cached_insight(
    state: AppState,
    cache_key: str,
    builder,
) -> tuple[Any, bool]:
    """Return cached deterministic UI data or compute it once."""
    cached = state.get_insight_cache(cache_key)
    if cached is not None:
        logger.debug(f"[insight-cache] HIT {cache_key}")
        return cached, True

    value = await builder()
    state.put_insight_cache(cache_key, value)
    logger.debug(f"[insight-cache] STORED {cache_key}")
    return value, False


# ---------------------------------------------------------------------------
# Project Loading
# ---------------------------------------------------------------------------


async def load_project(project_dir: str, state: AppState) -> dict[str, Any]:  # noqa: C901
    """Load a project directory, initializing DB connection and schema.

    Parameters
    ----------
    project_dir:
        Path to the project directory.
    state:
        Application state instance.

    Returns
    -------
    Project info dict on success.

    Raises
    ------
    ProjectError:
        If project validation or loading fails.
    """
    project_dir = str(Path(project_dir).expanduser().resolve())
    # Here, not in the endpoint, so startup auto-load is checked too.
    if is_hosted() and not in_catalog(project_dir):
        msg = "Project is not in the catalog"
        raise ProjectError(msg)

    is_valid, error = validate_project_dir(project_dir)
    if not is_valid:
        raise ProjectError(error)

    if is_hosted():
        # Lock-free hit first, so a cached project never waits on another project's load.
        shared = _shared_projects.get(project_dir)
        if shared is None:
            # ponytail: one lock for all loads; per-project locks if uncached loads pile up.
            async with _shared_projects_lock:
                shared = _shared_projects.get(project_dir)
                if shared is None:
                    loader = AppState()
                    try:
                        await _load_project_resources(project_dir, loader)
                    except BaseException:
                        # Private to this load, so no chat turn can be using them.
                        if loader.db is not None:
                            loader.db.close()
                        loader.clear_project()  # closes the half-opened runner
                        raise
                    shared = {name: getattr(loader, name) for name in _SHARED_PROJECT_FIELDS}
                    _shared_projects[project_dir] = shared
        state.clear_project()
        for name, value in shared.items():
            setattr(state, name, value)
        state.shared = True
    else:
        state.clear_project()
        await _load_project_resources(project_dir, state)
        add_recent_project(project_dir)

    state.project_loaded = True

    return {
        "path": project_dir,
        "name": get_project_name(project_dir),
        "tables": len(state.schema_info),
        "queries": len(state.example_queries_list),
        "has_time_series": bool(state.time_series_configs),
    }


# Attributes set by _load_project_resources. In hosted mode they are loaded
# once per project and copied (by reference) into every user's state.
_SHARED_PROJECT_FIELDS = (
    "env",
    "settings",
    "llm_client",
    "model",
    "llm_provider",
    "second_opinion_client",
    "second_opinion_model",
    "second_opinion_provider",
    "sql_dialect",
    "sql_runner",
    "project_dir",
    "db",
    "confirm_sql",
    "explain_sql",
    "clarify_sql",
    "show_provenance",
    "street_basemap",
    "_max_history_pairs",
    "_response_cache_max",
    "max_cost_usd_per_turn",
    "output_token_limit",
    "schema_info",
    "schema_text",
    "schema_map",
    "measure_rules",
    "time_series_configs",
    "example_queries_list",
    # Per-user toggles start from the project's defaults, so the prompt does too.
    "system_prompt",
    "_insight_cache",
)
# ponytail: projects stay loaded until restart; a changed project needs a restart.
_shared_projects: dict[str, dict[str, Any]] = {}
_shared_projects_lock = asyncio.Lock()


async def _load_project_resources(project_dir: str, state: AppState) -> None:  # noqa: C901
    """Load the parts of a project that do not depend on the user."""
    # The project's .env wins over the process environment.
    env_path = os.path.join(project_dir, ".env")
    env_file = env_path if os.path.exists(env_path) else None
    if is_hosted():
        # Several users load projects concurrently: never change os.environ.
        env = env_with_dotenv(env_file, override=True)
    else:
        # Restore the shell's values first so settings don't leak between projects.
        restore_original_env()
        if env_file:
            load_dotenv(env_file, override=True)
        env = dict(os.environ)
    settings = Settings.from_mapping(env)
    state.env = env
    state.settings = settings

    # Reinitialize LLM client
    init_llm_client(state, settings)
    init_second_opinion_client(state, settings)
    if state.llm_client is None:
        msg = "Failed to initialize LLM client. Check API key and provider settings."
        raise ProjectError(msg)

    # Validate database file exists for file-based databases
    db_path = settings.database.path
    if settings.database.mode in ("duckdb", "sqlite"):
        if not os.path.isabs(db_path):
            db_path = str(Path(project_dir) / db_path)
        if not os.path.exists(db_path):
            msg = f"Database file not found: {db_path}"
            raise ProjectError(msg)

    # Open the user store before touching state, so a failure here leaves the
    # project unloaded instead of loaded without persistence.
    try:
        project_db = open_project_db(project_dir)
    except (StoreError, sqlite3.Error, OSError) as e:
        msg = f"Failed to open {project_dir}/.datasight/datasight.db: {e}"
        raise ProjectError(msg) from e

    try:
        sql_runner = create_sql_runner_from_settings(
            settings.database,
            project_dir,
            sql_cache_max_bytes=settings.app.sql_cache_max_bytes,
        )
    except Exception as e:
        project_db.close()
        logger.exception("Failed to create SQL runner")
        msg = f"Failed to connect to database: {e}"
        raise ProjectError(msg) from e

    state.sql_dialect = settings.database.sql_dialect
    state.sql_runner = sql_runner
    state.db = project_db
    state.project_dir = project_dir

    # Load settings
    state.confirm_sql = settings.app.confirm_sql
    state.explain_sql = settings.app.explain_sql
    state.clarify_sql = settings.app.clarify_sql
    state.show_provenance = settings.app.show_provenance
    state.street_basemap = settings.app.street_basemap
    state._max_history_pairs = settings.app.max_history_pairs
    state._response_cache_max = settings.app.response_cache_max
    state.max_cost_usd_per_turn = settings.app.max_cost_usd_per_turn
    state.output_token_limit = settings.app.max_output_tokens

    # A shared file would show every user's queries in /api/query-log.
    state.query_log_path = None if is_hosted() else env.get("QUERY_LOG_PATH") or None

    # Load schema and introspect database
    user_desc = load_schema_description(env.get("SCHEMA_DESCRIPTION_PATH"), project_dir)
    user_desc = await resolve_schema_description_links(user_desc, env=env)

    schema_config = load_schema_config(None, project_dir)
    allowed_tables: set[str] | None = None
    if schema_config is not None:
        allowed_tables = {
            e["name"] for e in schema_config.get("tables", []) if e.get("name")
        } or None
    tables = await introspect_schema(
        state.sql_runner.run_sql,
        runner=state.sql_runner,
        allowed_tables=allowed_tables,
    )
    if schema_config is not None:
        tables = filter_tables(tables, schema_config)
    state.schema_info = [
        {
            "name": t.name,
            "row_count": t.row_count,
            "columns": [
                {"name": c.name, "dtype": c.dtype, "nullable": c.nullable} for c in t.columns
            ],
        }
        for t in tables
    ]

    if tables:
        total_rows = sum(t.row_count or 0 for t in tables)
        logger.info(f"Discovered {len(tables)} tables ({total_rows:,} total rows)")
    else:
        logger.warning("No tables discovered in the database")

    from datasight.identifiers import configure_runner_identifier_quoting

    configure_runner_identifier_quoting(state.sql_runner, state.schema_info)

    state.schema_text = format_schema_context(tables, user_desc)
    state.schema_map = build_schema_map(state.schema_info)
    measure_overrides = load_measure_overrides(None, project_dir)
    state.measure_rules = build_measure_rule_map(measure_overrides)

    measure_text = format_measure_prompt_context(
        await build_measure_overview(
            state.schema_info, state.sql_runner.run_sql, measure_overrides
        )
    )
    if measure_text:
        state.schema_text += measure_text

    time_series_configs = load_time_series_config(None, project_dir)
    state.time_series_configs = time_series_configs
    ts_text = format_time_series_prompt_context(time_series_configs)
    if ts_text:
        state.schema_text += ts_text

    example_queries = load_example_queries(env.get("EXAMPLE_QUERIES_PATH"), project_dir)
    state.example_queries_list = example_queries
    if example_queries:
        state.schema_text += format_example_queries(example_queries)
        logger.info(f"Loaded {len(example_queries)} example queries")

    state.rebuild_system_prompt()


# ---------------------------------------------------------------------------
# Startup
# ---------------------------------------------------------------------------


async def _startup() -> None:
    """Initialize the LLM client on startup."""
    from dotenv import load_dotenv

    load_dotenv()
    load_global_env(override=False)

    # Capture env after root + global .env are loaded as baseline for project
    # switching. Global API keys persist across switches; project values are
    # dropped when restore_original_env() runs.
    capture_original_env()

    if is_hosted() and alb_arn():
        try:
            # Plain PyJWT imports without its cryptography backend, but can't verify ES256.
            from jwt.algorithms import get_default_algorithms

            supported = "ES256" in get_default_algorithms()
        except ImportError:
            supported = False
        if not supported:
            msg = "DATASIGHT_ALB_ARN needs the hosted extra: pip install 'datasight[hosted]'"
            raise RuntimeError(msg)

    init_llm_client(_state)

    # Check for auto-load project
    auto_load_project = os.environ.get("DATASIGHT_AUTO_LOAD_PROJECT")
    if auto_load_project:
        try:
            await load_project(auto_load_project, _state)
            logger.info(f"Auto-loaded project: {auto_load_project}")
        except ProjectError as e:
            global _auto_load_retry_at
            _auto_load_retry_at = time.monotonic() + _AUTO_LOAD_RETRY_SECONDS
            logger.error(f"Failed to auto-load project {auto_load_project}: {e}")

    socket_path = os.environ.get("DATASIGHT_UNIX_SOCKET", "").strip()
    port = os.environ.get("PORT", "8084")
    if _state.project_loaded:
        logger.info(f"datasight ready (model={_state.model}, project={_state.project_dir})")
    else:
        logger.info(f"datasight ready (model={_state.model}, no project loaded)")
    if socket_path:
        print(f"\n  Ready — listening on UNIX socket {socket_path}\n")  # noqa: T201
    else:
        print(f"\n  Ready — open http://localhost:{port} in your browser\n")  # noqa: T201


# ---------------------------------------------------------------------------
# Tool Execution Helper
# ---------------------------------------------------------------------------

_SQL_TOOLS = ("run_sql", "visualize_data", "visualize_map")


async def execute_tool_web(
    name: str,
    input_data: dict[str, Any],
    state: AppState,
    session_id: str = "",
    user_question: str = "",
    turn_id: str = "",
) -> tuple[str, str | None, str | None, dict[str, Any], dict[str, Any] | None]:
    """Execute a tool call via the shared agent module.

    Returns (result_text_for_llm, optional_html_for_ui, optional_chart_html, meta, plotly_spec).
    """
    if state.sql_runner is None:
        msg = "SQL runner not initialized"
        raise ConfigurationError(msg)

    result = await execute_tool(
        name,
        input_data,
        run_sql=state.sql_runner.run_sql,
        schema_map=state.schema_map or None,
        dialect=state.sql_dialect,
        measure_rules=state.measure_rules or None,
        query_logger=state.query_logger,
        session_id=session_id,
        user_question=user_question,
        turn_id=turn_id,
    )
    return result.result_text, result.result_html, None, result.meta, result.plotly_spec


def _build_tool_provenance(
    *,
    turn_id: str,
    question: str,
    model: str,
    dialect: str,
    project_dir: str,
    tool_call_id: str,
    meta: dict[str, Any],
) -> dict[str, Any]:
    """Build answer provenance from tool metadata."""
    status = "error" if meta.get("error") else "success"
    return {
        "turn_id": turn_id,
        "question": question,
        "model": model,
        "dialect": dialect,
        "project_dir": project_dir,
        "tool_call_id": tool_call_id,
        "tool": meta.get("tool"),
        "sql": meta.get("sql"),
        "formatted_sql": meta.get("formatted_sql"),
        "validation": meta.get("validation", {"status": "not_run", "errors": []}),
        "execution": {
            "status": status,
            "execution_time_ms": meta.get("execution_time_ms"),
            "row_count": meta.get("row_count"),
            "column_count": meta.get("column_count"),
            "columns": meta.get("columns", []),
            "error": meta.get("error"),
            "timestamp": meta.get("timestamp"),
        },
    }


def _build_turn_provenance(
    *,
    turn_id: str,
    question: str,
    model: str,
    dialect: str,
    project_dir: str,
    tools: list[dict[str, Any]],
    cost_data: dict[str, Any],
    api_calls: int,
    input_tokens: int,
    output_tokens: int,
    cache_creation_input_tokens: int = 0,
    cache_read_input_tokens: int = 0,
) -> dict[str, Any]:
    """Build provenance payload for a completed assistant turn."""
    warnings = [
        f"{tool.get('tool') or 'tool'} failed: {tool['execution']['error']}"
        for tool in tools
        if tool.get("execution", {}).get("error")
    ]
    return {
        "turn_id": turn_id,
        "question": question,
        "model": model,
        "dialect": dialect,
        "project_dir": project_dir,
        "tools": tools,
        "llm": {
            "api_calls": api_calls,
            "input_tokens": input_tokens,
            "output_tokens": output_tokens,
            "cache_creation_input_tokens": cache_creation_input_tokens,
            "cache_read_input_tokens": cache_read_input_tokens,
            "estimated_cost": cost_data.get("estimated_cost"),
        },
        "warnings": warnings,
    }


def _compact_chart_tool_result_for_stream(
    data: dict[str, Any],
    *,
    session_id: str,
    event_index: int,
    can_fetch_spec: bool,
) -> dict[str, Any]:
    """Replace large resolved Plotly specs with a fetchable reference for SSE."""
    if not can_fetch_spec:
        return data
    if data.get("type") != "chart":
        return data
    if not (data.get("plotly_spec") or data.get("plotlySpec")):
        return data
    return {
        "html": "",
        "type": "chart",
        "title": data.get("title"),
        "plotly_spec_ref": {
            "session_id": session_id,
            "event_index": event_index,
        },
    }


# ---------------------------------------------------------------------------
# Chat Generator
# ---------------------------------------------------------------------------


def _truncate_session_at_turn(
    messages: list[dict[str, Any]],
    evt_log: list[dict[str, Any]],
    turn_index: int,
) -> None:
    """Drop turn ``turn_index`` and everything after it from a session.

    A turn is anchored by a user prompt: the Nth ``USER_MESSAGE`` event in
    ``evt_log`` and the Nth ``role=user`` string entry in ``messages``. After
    truncation, the next ``messages.append({"role": "user", ...})`` and matching
    user-message event resume the conversation cleanly at turn ``turn_index``.
    Out-of-range indices leave the lists untouched.
    """
    if turn_index < 0:
        return

    user_count = 0
    evt_cut = len(evt_log)
    for i, evt in enumerate(evt_log):
        if evt.get("event") == EventType.USER_MESSAGE:
            if user_count == turn_index:
                evt_cut = i
                break
            user_count += 1
    del evt_log[evt_cut:]

    user_count = 0
    msg_cut = len(messages)
    for i, msg in enumerate(messages):
        if msg.get("role") == "user" and isinstance(msg.get("content"), str):
            if user_count == turn_index:
                msg_cut = i
                break
            user_count += 1
    del messages[msg_cut:]


def _final_sql(events: list[dict[str, Any]]) -> str | None:
    """The last query in ``events`` that ran without error (maps excluded)."""
    for evt in reversed(events):
        data = evt.get("data") or {}
        if (
            evt.get("event") == EventType.TOOL_DONE
            and data.get("tool") in ("run_sql", "visualize_data")
            and data.get("sql")
            and not data.get("error")
        ):
            return data["sql"]
    return None


def _first_answer_start(events: list[dict[str, Any]], turn_start: int) -> int | None:
    """Where the first answer to the question re-asked at ``turn_start`` begins."""
    question = events[turn_start]["data"]["text"]
    start = None
    for i in range(turn_start - 1, -1, -1):
        evt = events[i]
        if evt.get("event") == EventType.USER_MESSAGE:
            if (evt.get("data") or {}).get("text") != question:
                break
            start = i
    return start


async def _rerun_answers(
    state: AppState, first_sql: str, second_sql: str
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Rerun two answers' final queries.

    The SQL comes from saved events, and an imported session can hold any
    SQL there, so only read-only queries run, on a read-only connection.
    """
    if state.sql_runner is None:
        msg = "No database connection."
        raise ConfigurationError(msg)
    for sql in (first_sql, second_sql):
        if not is_read_only_query(sql, state.sql_dialect):
            msg = "An answer's saved SQL is not a read-only query, so it was not rerun."
            raise ConfigurationError(msg)
    async with uncached_read_only(state.sql_runner) as runner:
        return await runner.run_sql(first_sql), await runner.run_sql(second_sql)


async def _compare_second_opinion(
    state: AppState, events: list[dict[str, Any]], turn_start: int, turn_id: str
) -> dict[str, Any] | None:
    """Compare a second opinion's final query result with the first answer's.

    Returns None when either answer has no query result to compare.
    """
    first_start = _first_answer_start(events, turn_start)
    if first_start is None or state.sql_runner is None:
        return None
    first_end = next(
        i
        for i in range(first_start + 1, turn_start + 1)
        if events[i].get("event") == EventType.USER_MESSAGE
    )
    first_sql = _final_sql(events[first_start:first_end])
    second_sql = _final_sql(events[turn_start:])
    if not first_sql or not second_sql:
        return None
    try:
        first, second = await _rerun_answers(state, first_sql, second_sql)
    except Exception:
        logger.exception("Could not rerun the queries to compare a second opinion")
        return None
    # Either result may have extra columns.
    same, detail = compare_results(second, first)
    if not same:
        same, detail = compare_results(first, second)
    # What the match allowed (units, rounding, relabeling), from "... match (notes)":
    # shown to the user, since a x1000 difference can be a units bug.
    note = detail.partition(" match (")[2].removesuffix(")") if same else ""
    return {
        "turn_id": turn_id,
        "first_sql": first_sql,
        "second_sql": second_sql,
        "same_result": same,
        **({"note": note} if note else {}),
    }


_SECOND_OPINION_PROMPT = (
    "\n\n## Second opinion\n"
    "The user is asking you this question again to compare your answer with "
    "another model's. Do not ask a clarifying question: answer the most "
    "reasonable reading of the question, and say which reading you chose."
)


async def generate_chat_response(  # noqa: C901
    message: str,
    session_id: str,
    state: AppState,
    request: Request | None = None,
    truncate_before_turn: int | None = None,
    second_opinion: bool = False,
) -> AsyncIterator[str]:
    """Generate SSE events for a chat message.

    With ``second_opinion``, the second-opinion model answers the latest
    question again, as a new turn. It sees the conversation before that
    question but not the answer it is a second opinion on.
    """
    llm_client, model, provider = state.llm_client, state.model, state.llm_provider
    if second_opinion:
        llm_client, model, provider = (
            state.second_opinion_client,
            state.second_opinion_model,
            state.second_opinion_provider,
        )
        if llm_client is None:
            msg = "No second-opinion model configured. Open Settings to choose one."
            raise ConfigurationError(msg)
    if llm_client is None:
        msg = "LLM not configured. Open Settings to add your API key."
        raise ConfigurationError(msg)

    # Load the conversation off the event loop; get_session_messages then hits the cache.
    conv = (
        await asyncio.to_thread(state.conversations.get, session_id)
        if state.conversations
        else None
    )
    messages = state.get_session_messages(session_id)
    evt_log_pre = conv["events"] if conv else []
    if truncate_before_turn is not None:
        _truncate_session_at_turn(messages, evt_log_pre, truncate_before_turn)
        if conv and truncate_before_turn == 0:
            conv["title"] = "Untitled"
    trim = state.trim_messages
    if second_opinion:
        starts = [
            i
            for i, m in enumerate(messages)
            if m.get("role") == "user" and isinstance(m.get("content"), str)
        ]
        if not starts:
            msg = "There is no question to ask another model."
            raise ConfigurationError(msg)
        # Re-ask the latest question; hide every answer to it from the model.
        message = messages[starts[-1]]["content"]
        while len(starts) > 1 and messages[starts[-2]]["content"] == message:
            starts.pop()
        hide_start, hide_end = starts[-1], len(messages)

        def trim(history: list[dict[str, Any]]) -> list[dict[str, Any]]:
            # Claude ties reasoning to the system prompt and messages it was
            # written after, and can reject it once they change. This view
            # changes both, so send no reasoning from before this turn.
            earlier = drop_blocks(history[:hide_start], REASONING_BLOCK_TYPES)
            return state.trim_messages(earlier + history[hide_end:])

    turn_first = len(messages)

    def drop_second_opinion_reasoning() -> None:
        """Remove a finished second opinion's reasoning from the saved history.

        It was written in the view above, so it is valid in no later request,
        which sends the first answer and the usual system prompt again.
        """
        if second_opinion:
            messages[turn_first:] = drop_blocks(messages[turn_first:], REASONING_BLOCK_TYPES)

    messages.append({"role": "user", "content": message})
    turn_id = str(uuid.uuid4())
    tool_provenance: list[dict[str, Any]] = []

    evt_log = evt_log_pre
    turn_start = len(evt_log)
    evt_log.append(
        {
            "event": EventType.USER_MESSAGE,
            "data": {
                "text": message,
                "turn_id": turn_id,
                **({"model": model} if second_opinion else {}),
            },
        }
    )

    if conv and conv["title"] == "Untitled":
        conv["title"] = message[:80] + ("..." if len(message) > 80 else "")
    await state.save_session(session_id)

    is_first_turn = len(messages) == 1

    # Check cache for first-turn questions
    if is_first_turn:
        cached = state.cache_get(message)
        if cached is not None:
            logger.info(f"[cache] HIT for question: {message[:60]}")
            for evt in cached["events"]:
                evt_log.append(evt)
                event_data = evt["data"]
                if evt["event"] == EventType.TOOL_RESULT:
                    event_index = len(evt_log) - 1
                    event_data = _compact_chart_tool_result_for_stream(
                        event_data,
                        session_id=session_id,
                        event_index=event_index,
                        can_fetch_spec=state.conversations is not None,
                    )
                    if event_data is not evt["data"]:
                        await state.save_session(session_id)
                yield f"event: {evt['event']}\ndata: {json.dumps(event_data)}\n\n"
            for msg in cached["messages"]:
                messages.append(msg)
            await state.save_session(session_id)
            cached_cost = cached.get("cost", {})
            yield f"event: done\ndata: {json.dumps(cached_cost)}\n\n"
            if cached.get("suggestions"):
                evt_log.append(
                    {
                        "event": EventType.SUGGESTIONS,
                        "data": {"suggestions": cached["suggestions"]},
                    }
                )
                await state.save_session(session_id)
                yield f"event: {EventType.SUGGESTIONS}\ndata: {json.dumps({'suggestions': cached['suggestions']})}\n\n"
            return

    _evt_start = len(evt_log)
    _msg_start = len(messages)
    turn_end: TurnEnd | None = None
    last_calls: ToolCalls | None = None  # usage so far, if the turn ends early

    async def log_turn_cost(usage: Any, api_calls: int) -> dict[str, Any]:
        log_query_cost(
            model,
            api_calls,
            usage.input_tokens,
            usage.output_tokens,
            cache_creation_input_tokens=usage.cache_creation_input_tokens,
            cache_read_input_tokens=usage.cache_read_input_tokens,
            provider=provider,
        )
        cost_data = build_cost_data(
            model,
            api_calls,
            usage.input_tokens,
            usage.output_tokens,
            cache_creation_input_tokens=usage.cache_creation_input_tokens,
            cache_read_input_tokens=usage.cache_read_input_tokens,
            provider=provider,
        )
        if state.query_logger:
            await asyncio.to_thread(
                state.query_logger.log_cost,
                session_id=session_id,
                user_question=message,
                api_calls=api_calls,
                input_tokens=usage.input_tokens,
                output_tokens=usage.output_tokens,
                cache_creation_input_tokens=usage.cache_creation_input_tokens,
                cache_read_input_tokens=usage.cache_read_input_tokens,
                estimated_cost=cost_data.get("estimated_cost"),
                turn_id=turn_id,
            )
        return cost_data

    async def log_early_end_cost() -> None:
        # A turn that ends early still spent its finished calls, and budgets count them.
        done = turn_end or last_calls
        if done is None:
            return
        try:
            await log_turn_cost(done.usage, done.api_calls)
        except Exception:  # cleanup: don't replace the error that ended the turn
            logger.exception("Failed to log the cost of an unfinished turn")

    turn = run_agent_turn(
        llm_client=llm_client,
        model=model,
        system_prompt=state.system_prompt + (_SECOND_OPINION_PROMPT if second_opinion else ""),
        messages=messages,
        tools=WEB_TOOLS,
        max_tokens=state.max_output_tokens,
        max_cost_usd=state.max_cost_usd_per_turn,
        provider=provider,
        trim=trim,
    )
    try:
        async for event in turn:
            if isinstance(event, TextDelta):
                yield f"event: token\ndata: {json.dumps({'text': event.text})}\n\n"
                continue
            if isinstance(event, TurnEnd):
                turn_end = event
                continue
            last_calls = event

            # Tool calls: close the explanation the model wrote before them.
            if event.text.strip():
                evt_log.append(
                    {"event": EventType.ASSISTANT_MESSAGE, "data": {"text": event.text}}
                )
                yield "event: explanation_done\ndata: {}\n\n"

            for block in event.calls:
                # Stop if the client disconnected (e.g. the user clicked Stop).
                if request is not None and await request.is_disconnected():
                    logger.info("[chat] Client disconnected before tool execution, stopping")
                    event.cancelled = True
                    event.results.append("Request cancelled by user.")
                    continue
                if event.cancelled:
                    event.results.append("Request cancelled by user.")
                    continue

                tool_input = dict(block.input)

                # SQL confirmation flow
                # A map has one query per layer, and each is confirmed (and can be
                # edited) separately. execute_tool rejects a map with too many layers
                # before running anything, so don't ask about those.
                confirm_targets: list[dict[str, Any]] = [tool_input]
                if block.name == "visualize_map":
                    tool_input = normalize_map_input(tool_input)
                    layers = tool_input["plotly_spec"]["layers"]
                    confirm_targets = (
                        [layer for layer in layers if isinstance(layer, dict)]
                        if len(layers) <= MAX_MAP_LAYERS
                        else []
                    )
                if state.confirm_sql and block.name in _SQL_TOOLS:
                    skip_reason: str | None = None
                    for target in confirm_targets:
                        async for evt in _handle_sql_confirmation(block, target, state):
                            if evt.startswith("SKIP:"):
                                skip_reason = evt[5:]
                                break
                            yield evt
                        if skip_reason is not None:
                            break
                    if skip_reason is not None:
                        event.results.append(skip_reason)
                        continue
                    if block.name == "visualize_map":
                        # Pick up edited layer SQL.
                        tool_input = normalize_map_input(tool_input)

                tool_start_data = {"tool": block.name, "input": tool_input}
                evt_log.append({"event": EventType.TOOL_START, "data": tool_start_data})
                yield f"event: {EventType.TOOL_START}\ndata: {json.dumps(tool_start_data)}\n\n"

                result_text, result_html, _, meta, plotly_spec = await execute_tool_web(
                    block.name,
                    tool_input,
                    state,
                    session_id=session_id,
                    user_question=message,
                    turn_id=turn_id,
                )
                # Record the result before yielding: if the client leaves
                # during a yield below, the turn must not mark this tool as unrun.
                event.results.append(result_text)

                is_chart = plotly_spec is not None
                if result_html or is_chart:
                    result_title = tool_input.get("title", message) if is_chart else message
                    tr_data: dict[str, Any] = {
                        # New chart results render from plotly_spec in the frontend. Do not stream
                        # the full iframe HTML as well; large srcdoc payloads were the source of
                        # intermittent blank charts during live streaming.
                        "html": "" if is_chart else result_html,
                        "type": "chart" if is_chart else "table",
                        "title": result_title,
                    }
                    if is_chart:
                        tr_data["plotly_spec"] = plotly_spec
                    evt_log.append({"event": EventType.TOOL_RESULT, "data": tr_data})
                    streamed_tr_data = _compact_chart_tool_result_for_stream(
                        tr_data,
                        session_id=session_id,
                        event_index=len(evt_log) - 1,
                        can_fetch_spec=state.conversations is not None,
                    )
                    if streamed_tr_data is not tr_data:
                        await state.save_session(session_id)
                    yield (
                        f"event: {EventType.TOOL_RESULT}\ndata: {json.dumps(streamed_tr_data)}\n\n"
                    )

                if meta:
                    evt_log.append({"event": EventType.TOOL_DONE, "data": meta})
                    yield f"event: {EventType.TOOL_DONE}\ndata: {json.dumps(meta)}\n\n"
                    if block.name in _SQL_TOOLS:
                        tool_provenance.append(
                            _build_tool_provenance(
                                turn_id=turn_id,
                                question=message,
                                model=model,
                                dialect=state.sql_dialect,
                                project_dir=state.project_dir or "",
                                tool_call_id=block.id,
                                meta=meta,
                            )
                        )
                    await state.save_session(session_id)
    except Exception as e:
        # Lets the turn record results for tool calls it was waiting on.
        await turn.aclose()
        drop_second_opinion_reasoning()
        if isinstance(e, LLMError):
            logger.error(f"LLM API error: {e}")
        else:
            logger.exception("Unexpected LLM error")
        evt_log.append({"event": EventType.ASSISTANT_MESSAGE, "data": {"text": f"Error: {e}"}})
        await state.save_session(session_id)
        await log_early_end_cost()
        yield f"event: token\ndata: {json.dumps({'text': f'Error: {e}'})}\n\n"
        yield "event: done\ndata: {}\n\n"
        return
    except BaseException:
        # Cancelled, or this generator was closed because the client left.
        # Close the turn so pending tool calls get results, then save the
        # finished history before the session lock is released. Shielded:
        # in a cancelled scope every await here would be cancelled too.
        with anyio.CancelScope(shield=True):
            await turn.aclose()
            drop_second_opinion_reasoning()
            await state.save_session(session_id)
            await log_early_end_cost()
        raise

    drop_second_opinion_reasoning()
    if turn_end is None:
        # Cancelled: the client is gone, so there is no one to send the rest to.
        logger.info(f"[chat] Client disconnected, stopped generation for session {session_id}")
        await state.save_session(session_id)
        await log_early_end_cost()
        return

    text = turn_end.text
    if turn_end.notice:
        separator = "\n\n" if text else ""
        yield f"event: token\ndata: {json.dumps({'text': separator + turn_end.notice})}\n\n"
        text = text + separator + turn_end.notice
    evt_log.append({"event": EventType.ASSISTANT_MESSAGE, "data": {"text": text}})
    await state.save_session(session_id)

    usage = turn_end.usage
    cost_data = await log_turn_cost(usage, turn_end.api_calls)

    provenance = _build_turn_provenance(
        turn_id=turn_id,
        question=message,
        model=model,
        dialect=state.sql_dialect,
        project_dir=state.project_dir or "",
        tools=tool_provenance,
        cost_data=cost_data,
        api_calls=turn_end.api_calls,
        input_tokens=usage.input_tokens,
        output_tokens=usage.output_tokens,
        cache_creation_input_tokens=usage.cache_creation_input_tokens,
        cache_read_input_tokens=usage.cache_read_input_tokens,
    )
    evt_log.append({"event": EventType.PROVENANCE, "data": provenance})
    await state.save_session(session_id)
    yield f"event: {EventType.PROVENANCE}\ndata: {json.dumps(provenance)}\n\n"

    if second_opinion:
        comparison = await _compare_second_opinion(state, evt_log, turn_start, turn_id)
        if comparison is not None:
            evt_log.append({"event": EventType.SECOND_OPINION, "data": comparison})
            await state.save_session(session_id)
            yield f"event: {EventType.SECOND_OPINION}\ndata: {json.dumps(comparison)}\n\n"

    # Cache complete first-turn answers
    if is_first_turn and turn_end.reason == "end_turn":
        state.cache_put(
            message,
            {
                "events": list(evt_log[_evt_start:]),
                "messages": list(messages[_msg_start:]),
                "suggestions": turn_end.suggestions,
                "cost": cost_data,
            },
        )
        logger.info(f"[cache] STORED for question: {message[:60]}")

    yield f"event: done\ndata: {json.dumps(cost_data)}\n\n"

    if turn_end.suggestions:
        evt_log.append(
            {"event": EventType.SUGGESTIONS, "data": {"suggestions": turn_end.suggestions}}
        )
        await state.save_session(session_id)
        yield (
            f"event: {EventType.SUGGESTIONS}\n"
            f"data: {json.dumps({'suggestions': turn_end.suggestions})}\n\n"
        )


async def _handle_sql_confirmation(
    block: ToolUseBlock,
    tool_input: dict[str, Any],
    state: AppState,
) -> AsyncIterator[str]:
    """Handle SQL confirmation flow.

    Yields SSE events for confirmation UI. If confirmation is rejected or times out,
    yields a "SKIP:..." event with the tool result content.
    """
    request_id = uuid.uuid4().hex[:12]
    confirm_event = asyncio.Event()
    state.pending_confirms[request_id] = {
        "owner": request_user(),
        "event": confirm_event,
        "action": None,
        "sql": None,
    }
    confirm_data = {
        "request_id": request_id,
        "tool": block.name,
        "sql": tool_input.get("sql", ""),
    }
    yield f"event: {EventType.CONFIRM_SQL}\ndata: {json.dumps(confirm_data)}\n\n"

    try:
        await asyncio.wait_for(confirm_event.wait(), timeout=300)
    except asyncio.TimeoutError:
        state.pending_confirms.pop(request_id, None)
        yield "SKIP:SQL confirmation timed out."
        return

    decision = state.pending_confirms.pop(request_id, {})
    action = decision.get("action", "reject")

    if action == "reject":
        yield "event: sql_rejected\ndata: {}\n\n"
        yield "SKIP:User rejected this SQL query. Ask what they'd like changed."
    elif action == "edit" and decision.get("sql"):
        tool_input["sql"] = decision["sql"]


# ---------------------------------------------------------------------------
# Routes
# ---------------------------------------------------------------------------


@app.get("/", response_class=HTMLResponse)
async def index():
    return FileResponse(_INDEX_HTML, media_type="text/html")


@app.get("/api/schema")
async def get_schema(state: AppState = Depends(get_state)):
    """Return discovered database schema for the sidebar."""
    return {"tables": state.schema_info}


@app.get("/api/dataset-overview")
async def get_dataset_overview(table: str | None = None, state: AppState = Depends(get_state)):
    """Return a deterministic overview of the loaded dataset."""
    if not state.project_loaded or not state.schema_info or state.sql_runner is None:
        return {"error": "No dataset loaded"}

    sql_runner = state.sql_runner
    schema_info = state.schema_info
    cache_key = "dataset-overview"
    if table:
        table_info = find_table_info(state.schema_info, table)
        if table_info is None:
            return {"error": f"Table not found: {table}"}
        schema_info = [table_info]
        cache_key = f"dataset-overview:{table_info['name'].lower()}"

    overview, cached = await _get_cached_insight(
        state,
        cache_key,
        lambda: build_dataset_overview(schema_info, sql_runner.run_sql),
    )
    return {"overview": overview, "cached": cached}


@app.get("/api/measure-overview")
async def get_measure_overview(table: str | None = None, state: AppState = Depends(get_state)):
    """Return a deterministic view of likely measures and aggregations."""
    if not state.project_loaded or state.sql_runner is None:
        return {"error": "No dataset loaded"}

    sql_runner = state.sql_runner
    schema_info = state.schema_info
    cache_key = "measure-overview"
    if table:
        table_info = find_table_info(state.schema_info, table)
        if table_info is None:
            return {"error": f"Table not found: {table}"}
        schema_info = [table_info]
        cache_key = f"measure-overview:{table_info['name'].lower()}"

    overview, cached = await _get_cached_insight(
        state,
        cache_key,
        lambda: build_measure_overview(
            schema_info,
            sql_runner.run_sql,
            load_measure_overrides(None, state.project_dir or ""),
        ),
    )
    return {"overview": overview, "cached": cached}


@app.get("/api/dimension-overview")
async def get_dimension_overview(table: str | None = None, state: AppState = Depends(get_state)):
    """Return a deterministic view of likely grouping dimensions."""
    if not state.project_loaded or state.sql_runner is None:
        return {"error": "No dataset loaded"}

    sql_runner = state.sql_runner
    schema_info = state.schema_info
    cache_key = "dimension-overview"
    if table:
        table_info = find_table_info(state.schema_info, table)
        if table_info is None:
            return {"error": f"Table not found: {table}"}
        schema_info = [table_info]
        cache_key = f"dimension-overview:{table_info['name'].lower()}"

    overview, cached = await _get_cached_insight(
        state,
        cache_key,
        lambda: build_dimension_overview(schema_info, sql_runner.run_sql),
    )
    return {"overview": overview, "cached": cached}


@app.get("/api/quality-overview")
async def get_quality_overview(table: str | None = None, state: AppState = Depends(get_state)):
    """Return a deterministic view of basic data quality signals."""
    if not state.project_loaded or state.sql_runner is None:
        return {"error": "No dataset loaded"}

    sql_runner = state.sql_runner
    schema_info = state.schema_info
    cache_key = "quality-overview"
    if table:
        table_info = find_table_info(state.schema_info, table)
        if table_info is None:
            return {"error": f"Table not found: {table}"}
        schema_info = [table_info]
        cache_key = f"quality-overview:{table_info['name'].lower()}"

    overview, cached = await _get_cached_insight(
        state,
        cache_key,
        lambda: build_quality_overview(
            schema_info, sql_runner.run_sql, sql_dialect=state.sql_dialect
        ),
    )
    return {"overview": overview, "cached": cached}


@app.get("/api/timeseries-overview")
async def get_timeseries_overview(table: str | None = None, state: AppState = Depends(get_state)):
    """Return temporal completeness checks for declared time series."""
    if not state.project_loaded or state.sql_runner is None:
        return {"error": "No dataset loaded"}

    sql_runner = state.sql_runner
    configs = state.time_series_configs
    if not configs:
        return {
            "overview": {
                "configs": [],
                "summaries": [],
                "issues": [],
                "notes": ["No time_series.yaml found in the project directory."],
            },
            "cached": False,
        }

    if table:
        configs = [c for c in configs if c["table"].lower() == table.lower()]

    cache_key = f"timeseries-overview:{table.lower() if table else 'all'}"

    overview, cached = await _get_cached_insight(
        state,
        cache_key,
        lambda: build_time_series_quality(configs, sql_runner.run_sql),
    )
    overview["configs"] = configs
    return {"overview": overview, "cached": cached}


@app.get("/api/trend-overview")
async def get_trend_overview(table: str | None = None, state: AppState = Depends(get_state)):
    """Return a deterministic view of likely time-series analyses."""
    if not state.project_loaded or state.sql_runner is None:
        return {"error": "No dataset loaded"}

    sql_runner = state.sql_runner
    schema_info = state.schema_info
    cache_key = "trend-overview"
    if table:
        table_info = find_table_info(state.schema_info, table)
        if table_info is None:
            return {"error": f"Table not found: {table}"}
        schema_info = [table_info]
        cache_key = f"trend-overview:{table_info['name'].lower()}"

    overview, cached = await _get_cached_insight(
        state,
        cache_key,
        lambda: build_trend_overview(
            schema_info,
            sql_runner.run_sql,
            load_measure_overrides(None, state.project_dir or ""),
        ),
    )
    return {"overview": overview, "cached": cached}


@app.get("/api/queries")
async def get_queries(state: AppState = Depends(get_state)):
    """Return example queries."""
    return {"queries": state.example_queries_list}


@app.get("/api/recipes")
async def get_recipes(state: AppState = Depends(get_state)):
    """Return reusable prompt recipes derived from the loaded schema."""
    if not state.project_loaded or state.sql_runner is None:
        return {"recipes": [], "error": "No dataset loaded"}

    sql_runner = state.sql_runner
    recipes, cached = await _get_cached_insight(
        state,
        "prompt-recipes",
        lambda: build_prompt_recipes(
            state.schema_info,
            sql_runner.run_sql,
            load_measure_overrides(None, state.project_dir or ""),
        ),
    )
    return {"recipes": recipes, "cached": cached}


def _log_summary_cost(state: AppState, usage: Any) -> None:
    """Log a summary's cost like a chat turn's, so it counts toward budgets."""
    if not state.query_logger:
        return
    cost = build_cost_data(
        state.model,
        1,
        usage.input_tokens,
        usage.output_tokens,
        cache_creation_input_tokens=usage.cache_creation_input_tokens,
        cache_read_input_tokens=usage.cache_read_input_tokens,
        provider=state.llm_provider,
    )
    state.query_logger.log_cost(
        session_id="",
        user_question="(dataset summary)",
        api_calls=1,
        input_tokens=usage.input_tokens,
        output_tokens=usage.output_tokens,
        cache_creation_input_tokens=usage.cache_creation_input_tokens,
        cache_read_input_tokens=usage.cache_read_input_tokens,
        estimated_cost=cost.get("estimated_cost"),
    )


@app.get("/api/summarize")
async def summarize_dataset(state: AppState = Depends(get_state)):
    """Generate an LLM-powered summary of the dataset."""
    if not state.project_loaded or not state.schema_info:
        return StreamingResponse(
            iter([f'event: {EventType.ERROR}\ndata: {{"error":"No dataset loaded"}}\n\n']),
            media_type="text/event-stream",
        )

    schema_parts = []
    total_rows = 0
    for t in state.schema_info:
        row_count = t.get("row_count") or 0
        total_rows += row_count
        cols = ", ".join(c["name"] for c in t.get("columns", [])[:10])
        if len(t.get("columns", [])) > 10:
            cols += f", ... ({len(t['columns'])} total)"
        schema_parts.append(f"- **{t['name']}** ({row_count:,} rows): {cols}")

    prompt = f"""Summarize this dataset in 2-3 short paragraphs. Describe:
1. What the data appears to represent (domain/purpose)
2. The key tables and how they might relate
3. What kinds of questions or analyses a user could explore

Be concise and helpful. Use markdown formatting.

## Dataset Schema
{total_rows:,} total rows across {len(state.schema_info)} tables:

{chr(10).join(schema_parts)}"""

    async def generate():
        if state.llm_client is None:
            yield f'event: {EventType.ERROR}\ndata: {{"error":"LLM not initialized"}}\n\n'
            return

        try:
            async with aclosing(
                state.llm_client.stream_message(
                    model=state.model,
                    max_tokens=state.max_output_tokens,
                    system="You are a helpful data analyst. Provide clear, concise summaries.",
                    tools=[],
                    messages=[{"role": "user", "content": prompt}],
                )
            ) as stream:
                async for item in stream:
                    if isinstance(item, str):
                        yield f"event: token\ndata: {json.dumps({'text': item})}\n\n"
                    else:
                        _log_summary_cost(state, item.usage)
            yield "event: done\ndata: {}\n\n"
        except Exception as e:
            logger.exception("Summarize error")
            yield f"event: {EventType.ERROR}\ndata: {json.dumps({'error': str(e)})}\n\n"

    return _throttled_stream(state, generate)


@app.get("/healthz")
async def healthz():
    """Liveness check for load balancers; outside /api/, so it needs no user."""
    return {"ok": True}


@app.get("/api/project")
async def get_current_project(request: Request, state: AppState = Depends(get_state)):
    """Return current project info, or null if no project is loaded."""
    return {"hosted": is_hosted(), "user": current_user(request), **_project_status(state)}


def _project_status(state: AppState) -> dict[str, Any]:
    if state.is_ephemeral:
        return {
            "loaded": True,
            "path": None,
            "name": "Quick Explore",
            "is_ephemeral": True,
            "tables": state.ephemeral_tables_info,
            "sql_dialect": state.sql_dialect,
        }
    if not state.project_loaded or state.project_dir is None:
        return {
            "loaded": False,
            "path": None,
            "name": None,
            "is_ephemeral": False,
            "sql_dialect": state.sql_dialect,
        }
    return {
        "loaded": True,
        "path": state.project_dir,
        "name": get_project_name(state.project_dir),
        "is_ephemeral": False,
        "has_time_series": bool(state.time_series_configs),
        "sql_dialect": state.sql_dialect,
    }


@app.get("/api/projects/recent")
async def get_recent_projects(state: AppState = Depends(get_state)):
    """Return list of recent projects (in hosted mode, the project catalog)."""
    if is_hosted():
        projects = [{"path": p} for p in project_catalog()]
    else:
        projects = load_recent_projects()
    return {
        "projects": [
            {
                "path": p["path"],
                "name": get_project_name(p["path"]),
                "last_used": p.get("last_used", ""),
                "is_current": state.project_loaded and p["path"] == state.project_dir,
            }
            for p in projects
        ]
    }


@app.post("/api/projects/validate")
async def validate_project_endpoint(request: Request):
    """Validate a project directory before loading."""
    body = await request.json()
    project_path = body.get("path", "")
    is_valid, error = validate_project_dir(project_path)
    return {"valid": is_valid, "error": error}


@app.post("/api/projects/load")
async def load_project_endpoint(request: Request, state: AppState = Depends(get_state)):
    """Load a project directory."""
    body = await request.json()
    project_path = body.get("path", "")

    async with state.state_lock:
        try:
            result = await load_project(project_path, state)
            return {"success": True, **result}
        except ProjectError as e:
            logger.error(f"Failed to load project {project_path}: {e}")
            return {"success": False, "error": str(e)}
        except Exception as e:
            logger.exception("Unexpected error loading project")
            return {"success": False, "error": str(e)}


@app.delete("/api/projects/recent/{project_path:path}")
async def remove_project_from_recent(project_path: str):
    """Remove a project from the recent list."""
    from urllib.parse import unquote

    decoded_path = unquote(project_path)
    if not decoded_path.startswith("/"):
        decoded_path = "/" + decoded_path
    remove_recent_project(decoded_path)
    return {"success": True}


# ---------------------------------------------------------------------------
# Explore endpoints (quick file exploration without project setup)
# ---------------------------------------------------------------------------


@app.post("/api/explore")
async def explore_files(request: Request, state: AppState = Depends(get_state)):
    """Create an ephemeral session from file paths, once no export is using the project."""
    async with state.state_lock:
        return await _explore_files(request, state)


async def _explore_files(request: Request, state: AppState) -> dict[str, Any]:
    """Create an ephemeral session from file paths.

    Request body:
        paths: list of file/directory paths to explore

    Returns:
        success: bool
        tables: list of table info dicts (name, path, type)
        error: optional error message
    """
    body = await request.json()
    file_paths = body.get("paths", [])

    if not file_paths:
        return {"success": False, "error": "No file paths provided"}

    try:
        # Clear any existing project/session
        state.clear_project()

        # Restore original env to prevent leaking settings from previous projects
        restore_original_env()

        # Load settings from environment (for LLM config, app preferences)
        settings = Settings.from_env(None)

        # Try to initialize LLM client (not required for data loading)
        init_llm_client(state)
        init_second_opinion_client(state, settings)

        # Apply app settings
        state.confirm_sql = settings.app.confirm_sql
        state.explain_sql = settings.app.explain_sql
        state.clarify_sql = settings.app.clarify_sql
        state.show_provenance = settings.app.show_provenance
        state.street_basemap = settings.app.street_basemap
        state._max_history_pairs = settings.app.max_history_pairs
        state._response_cache_max = settings.app.response_cache_max
        state.max_cost_usd_per_turn = settings.app.max_cost_usd_per_turn
        state.output_token_limit = settings.app.max_output_tokens

        # Route file-backed exploration through whichever backend the
        # current settings point at (Spark when DB_MODE=spark, else DuckDB).
        from datasight.explore import create_files_session_for_settings
        from datasight.runner import SparkConnectRunner

        runner, tables_info = create_files_session_for_settings(file_paths, settings.database)
        state.sql_runner = runner
        state.is_ephemeral = True
        state.ephemeral_tables_info = tables_info
        # Dialect must match the effective runner, not the configured DB_MODE:
        # for DB_MODE=postgres/flightsql/sqlite the file session falls back to
        # an in-memory DuckDB, so SQL must be generated as DuckDB rather than
        # the configured backend's dialect.
        state.sql_dialect = "spark" if isinstance(runner, SparkConnectRunner) else "duckdb"
        state.project_loaded = True

        # Introspect schema
        tables = await introspect_schema(state.sql_runner.run_sql, runner=state.sql_runner)
        state.schema_info = [
            {
                "name": t.name,
                "row_count": t.row_count,
                "columns": [
                    {"name": c.name, "dtype": c.dtype, "nullable": c.nullable} for c in t.columns
                ],
            }
            for t in tables
        ]

        # Build schema context (no user description for ephemeral sessions)
        state.schema_text = format_schema_context(tables, user_description=None)
        state.schema_map = build_schema_map(state.schema_info)
        measure_text = format_measure_prompt_context(
            await build_measure_overview(
                state.schema_info, state.sql_runner.run_sql, overrides=None
            )
        )
        if measure_text:
            state.schema_text += measure_text

        # Build system prompt (use rebuild to get mode="web")
        state.rebuild_system_prompt()

        # Set up ephemeral storage (in-memory only)
        state.example_queries_list = []

        logger.info(f"Created ephemeral session with {len(tables_info)} tables")

        return {
            "success": True,
            "tables": tables_info,
            "schema_info": state.schema_info,
            "llm_connected": state.llm_client is not None and _has_llm_api_key(),
        }

    except ConfigurationError as e:
        logger.error(f"Failed to create ephemeral session: {e}")
        return {"success": False, "error": str(e)}
    except Exception as e:
        logger.exception("Unexpected error creating ephemeral session")
        return {"success": False, "error": str(e)}


@app.post("/api/explore/exit")
async def exit_explore_session(state: AppState = Depends(get_state)):
    """Tear down an ephemeral explore session and return to the unloaded
    state, so the UI can render the landing page again.

    Without this, a user who picks a CSV + starter on the landing page
    can't get back to pick a different file or starter without
    restarting the server — the projectLoaded flag latches on with no
    affordance to clear it.

    Refuses to clear non-ephemeral state so a stray request can't wipe
    a real loaded project.
    """
    async with state.state_lock:
        if not state.is_ephemeral:
            return {"success": False, "error": "Not in an ephemeral explore session"}
        state.clear_project()
        restore_original_env()
    return {"success": True}


@app.post("/api/explore/check-project-path")
async def check_project_path(request: Request):
    """Check if a project directory already contains project files.

    Returns which files already exist so the frontend can prompt to overwrite.
    """
    body = await request.json()
    project_path = body.get("path", "")
    if not project_path:
        return {"exists": False, "files": []}

    dest = Path(project_path).resolve()
    existing: list[str] = []
    for name in (".env", "schema_description.md", "queries.yaml", "data.duckdb"):
        if (dest / name).exists():
            existing.append(name)

    return {"exists": bool(existing), "files": existing}


@app.post("/api/explore/save-project")
async def save_explore_as_project(request: Request, state: AppState = Depends(get_state)):
    """Save the current ephemeral session as a project.

    Request body:
        path: directory path to create the project in
        name: optional project name

    Returns:
        success: bool
        path: path to the created project
        error: optional error message
    """
    if not state.is_ephemeral:
        return {"success": False, "error": "No ephemeral session active"}

    body = await request.json()
    project_path = body.get("path", "")
    project_name = body.get("name")

    if not project_path:
        return {"success": False, "error": "Project path is required"}

    try:
        # Save as project
        saved_path = save_ephemeral_as_project(
            runner=state.sql_runner,
            tables_info=state.ephemeral_tables_info,
            project_dir=project_path,
            project_name=project_name,
        )
        await _write_measure_overrides_scaffold(saved_path, state.schema_info, state.sql_runner)

        # Load the newly created project
        result = await load_project(saved_path, state)

        return {"success": True, "path": saved_path, **result}

    except Exception as e:
        logger.exception("Failed to save project")
        return {"success": False, "error": str(e)}


@app.post("/api/add-files")
async def add_files_endpoint(request: Request, state: AppState = Depends(get_state)):
    """Add files/tables to the current session, once no export is using its database."""
    async with state.state_lock:
        return await _add_files(request, state)


async def _add_files(  # noqa: C901
    request: Request, state: AppState
) -> dict[str, Any]:
    """Add files/tables to the current session (explore or project).

    Request body:
        paths: list of file/directory paths to add

    Returns:
        success: bool
        added: list of table info dicts for newly created views
        error: optional error message
    """
    body = await request.json()
    file_paths = body.get("paths", [])

    if not file_paths:
        return {"success": False, "error": "No file paths provided"}
    if state.sql_runner is None:
        return {"success": False, "error": "No data loaded"}

    try:
        # Get existing table names to avoid collisions
        existing_names = {t["name"] for t in state.schema_info}

        # Get a writable DuckDB connection
        import duckdb as _duckdb

        from datasight.runner import DuckDBRunner, EphemeralDuckDBRunner

        runner = state.sql_runner
        if isinstance(runner, CachingSqlRunner):
            runner = runner._inner
        conn: _duckdb.DuckDBPyConnection | None = None
        reopen_readonly = False

        if isinstance(runner, EphemeralDuckDBRunner) and runner._conn is not None:
            conn = runner._conn
        elif isinstance(runner, DuckDBRunner):
            db_path = runner._database_path
            # Cached DataFrames can keep DuckDB buffers alive and block a
            # read-write reopen of the same file; drop them before closing.
            state.clear_sql_cache()
            runner.close()
            import gc

            gc.collect()
            conn = _duckdb.connect(db_path, read_only=False)
            reopen_readonly = True

        if conn is None:
            return {"success": False, "error": "Cannot add files to this database type"}

        new_tables = add_files_to_connection(conn, file_paths, existing_names)

        # For project mode DuckDB, close writable connection and reopen read-only
        if reopen_readonly and isinstance(runner, DuckDBRunner):
            conn.close()
            runner._connect()

        # Update state
        if state.is_ephemeral:
            state.ephemeral_tables_info.extend(new_tables)

        # New tables invalidate any cached schema/result queries.
        state.clear_sql_cache()

        # Re-introspect schema
        tables = await introspect_schema(state.sql_runner.run_sql, runner=state.sql_runner)
        state.schema_info = [
            {
                "name": t.name,
                "row_count": t.row_count,
                "columns": [
                    {"name": c.name, "dtype": c.dtype, "nullable": c.nullable} for c in t.columns
                ],
            }
            for t in tables
        ]
        state.schema_text = format_schema_context(
            tables,
            user_description=None if state.is_ephemeral else _load_user_description(state),
        )
        state.schema_map = build_schema_map(state.schema_info)
        state.rebuild_system_prompt()

        logger.info(f"Added {len(new_tables)} table(s) to session")

        return {
            "success": True,
            "added": new_tables,
            "schema_info": state.schema_info,
        }

    except ConfigurationError as e:
        return {"success": False, "error": str(e)}
    except Exception as e:
        logger.exception("Failed to add files")
        return {"success": False, "error": str(e)}


def _load_user_description(state: AppState) -> str | None:
    """Load user schema description for the current project."""
    if state.project_dir:
        return load_schema_description(state.env.get("SCHEMA_DESCRIPTION_PATH"), state.project_dir)
    return None


def _normalize_measure_override_text(text: str) -> str:
    normalized = text if text.endswith("\n") else text + "\n"
    return normalized


def _validate_measure_override_entries(  # noqa: C901
    entries: list[dict[str, Any]],
    schema_info: list[dict[str, Any]],
) -> tuple[list[str], list[str]]:
    errors: list[str] = []
    warnings: list[str] = []
    table_map = {str(table["name"]): table for table in schema_info}
    seen: set[tuple[str, str]] = set()
    valid_aggregations = {"sum", "avg", "min", "max"}
    valid_average_strategies = {"avg", "weighted_avg"}
    valid_formats = {"currency", "percent", "integer", "float", "decimal", "mw", "mwh", "kwh"}
    valid_chart_types = {"line", "bar", "area", "scatter", "heatmap"}

    for index, entry in enumerate(entries, start=1):
        if not isinstance(entry, dict):
            errors.append(f"Entry {index} must be a mapping.")
            continue

        table_name = str(entry.get("table") or "")
        column_name = str(entry.get("column") or entry.get("name") or "")
        expression = str(entry.get("expression") or entry.get("sql_expression") or "")
        label = f"Entry {index}"

        if not table_name:
            errors.append(f"{label} is missing `table`.")
            continue
        if not column_name:
            errors.append(f"{label} is missing `column` or `name`.")
            continue

        key = (table_name, column_name)
        if key in seen:
            warnings.append(
                f"Duplicate override for {table_name}.{column_name}; later entries win."
            )
        seen.add(key)

        table = table_map.get(table_name)
        if table is None:
            errors.append(f"{table_name}.{column_name}: table not found.")
            continue

        columns = {str(column["name"]): column for column in table.get("columns", [])}
        has_physical_column = column_name in columns
        if not has_physical_column and not expression:
            errors.append(f"{table_name}.{column_name}: column not found.")
            continue
        if expression and not str(entry.get("name") or "").strip() and not entry.get("column"):
            errors.append(f"{table_name}.{column_name}: calculated measures must include `name`.")
            continue

        default_aggregation = entry.get("default_aggregation")
        if default_aggregation and str(default_aggregation) not in valid_aggregations:
            errors.append(
                f"{table_name}.{column_name}: invalid default_aggregation `{default_aggregation}`."
            )

        average_strategy = entry.get("average_strategy")
        if average_strategy and str(average_strategy) not in valid_average_strategies:
            errors.append(
                f"{table_name}.{column_name}: invalid average_strategy `{average_strategy}`."
            )

        display_name = entry.get("display_name")
        if display_name is not None and not str(display_name).strip():
            errors.append(f"{table_name}.{column_name}: display_name cannot be blank.")

        fmt = entry.get("format")
        if fmt and str(fmt) not in valid_formats:
            errors.append(f"{table_name}.{column_name}: invalid format `{fmt}`.")

        weight_column = str(entry.get("weight_column") or "")
        if weight_column and weight_column not in columns:
            errors.append(
                f"{table_name}.{column_name}: weight_column `{weight_column}` not found."
            )

        allowed = entry.get("allowed_aggregations") or []
        if allowed and not isinstance(allowed, list):
            errors.append(f"{table_name}.{column_name}: allowed_aggregations must be a list.")
        elif any(str(value) not in valid_aggregations for value in allowed):
            errors.append(
                f"{table_name}.{column_name}: allowed_aggregations contains invalid values."
            )

        forbidden = entry.get("forbidden_aggregations") or []
        if forbidden and not isinstance(forbidden, list):
            errors.append(f"{table_name}.{column_name}: forbidden_aggregations must be a list.")
        elif any(str(value) not in valid_aggregations for value in forbidden):
            errors.append(
                f"{table_name}.{column_name}: forbidden_aggregations contains invalid values."
            )

        chart_types = entry.get("preferred_chart_types") or []
        if chart_types and not isinstance(chart_types, list):
            errors.append(f"{table_name}.{column_name}: preferred_chart_types must be a list.")
        elif any(str(value) not in valid_chart_types for value in chart_types):
            errors.append(
                f"{table_name}.{column_name}: preferred_chart_types contains invalid values."
            )

    return errors, warnings


def _serialize_measure_override_entries(entries: list[dict[str, Any]]) -> str:
    return format_measure_overrides_yaml({"measures": entries})


async def _write_measure_overrides_scaffold(
    project_dir: str,
    schema_info: list[dict[str, Any]],
    sql_runner: SqlRunner | None,
) -> str | None:
    """Seed measures.yaml from inferred measures if it does not already exist."""
    if sql_runner is None:
        return None

    path = Path(project_dir) / "measures.yaml"
    if path.exists():
        return None

    measure_data = await build_measure_overview(schema_info, sql_runner.run_sql, overrides=None)
    path.write_text(format_measure_overrides_yaml(measure_data), encoding="utf-8")
    return path.name


@app.get("/api/explore/scan-cwd")
async def explore_scan_cwd(state: AppState = Depends(get_state)):
    """Scan the server's working directory for CSV/Parquet/Excel files.

    Returns an empty list once a project or ephemeral session is loaded so
    the landing page only surfaces discovered files on a fresh launch.
    """
    if state.project_loaded:
        return {"directory": str(Path.cwd()), "files": [], "truncated": False}

    directory = Path.cwd()
    files, truncated = scan_directory_for_data_files(directory)
    return {
        "directory": str(directory),
        "files": files,
        "truncated": truncated,
    }


def _is_local_client(request: Request) -> bool:
    """Treat unix-socket and 127.x / ::1 loopback callers as local.

    ``datasight run`` defaults to ``127.0.0.1`` but exposes ``--host``,
    so a user could bind to ``0.0.0.0`` and inadvertently let remote
    callers enumerate the server's filesystem via the browse endpoint.
    """
    client = request.client
    if client is None:
        return True
    host = client.host or ""
    if not host:
        return True
    return host == "::1" or host == "localhost" or host.startswith("127.")


@app.get("/api/explore/browse")
async def explore_browse(request: Request, path: str | None = None):
    """List subdirectories and openable data files for the file-browser
    modal.

    Browsers can't expose absolute filesystem paths from a native file
    picker, but DuckDB's ``read_csv_auto`` needs one. Since
    ``datasight run`` is local-first the server can walk the filesystem
    and return the path string the user picked back to the client.

    Restricted to loopback / unix-socket callers so a non-default
    ``--host 0.0.0.0`` deployment doesn't leak server filesystem
    contents to the network.
    """
    if not _is_local_client(request):
        raise HTTPException(
            status_code=403,
            detail="File browsing is restricted to local clients",
        )
    return browse_directory(path)


@app.get("/api/explore/status")
async def explore_status(state: AppState = Depends(get_state)):
    """Get the current explore session status."""
    return {
        "is_ephemeral": state.is_ephemeral,
        "tables": state.ephemeral_tables_info if state.is_ephemeral else [],
        "project_loaded": state.project_loaded,
        "project_dir": state.project_dir,
    }


@app.post("/api/explore/generate-project")
async def generate_project(request: Request, state: AppState = Depends(get_state)):  # noqa: C901
    """Save ephemeral session as a project with LLM-generated documentation.

    Streams SSE events for progress, token output, and completion.

    Request body:
        path: project directory
        name: optional project name
        description: optional user description of the data
    """
    body = await request.json()
    project_path = body.get("path", "")
    project_name = body.get("name")
    user_description = body.get("description")

    async def generate():  # noqa: C901
        try:
            # Validate state
            if state.sql_runner is None:
                yield _sse("error", {"error": "No data loaded"})
                return
            if not project_path:
                yield _sse("error", {"error": "Project path is required"})
                return
            if state.llm_client is None:
                yield _sse("error", {"error": "LLM client not configured. Check API key."})
                return

            # Step 1: Save base project structure
            yield _sse("status", {"step": "saving", "message": "Creating project structure..."})
            saved_path = save_ephemeral_as_project(
                runner=state.sql_runner,
                tables_info=state.ephemeral_tables_info,
                project_dir=project_path,
                project_name=project_name,
            )

            # Step 2: Sample enum + timestamp columns
            yield _sse("status", {"step": "sampling", "message": "Sampling column values..."})
            tables = await introspect_schema(state.sql_runner.run_sql, runner=state.sql_runner)
            samples_text = await sample_enum_columns(state.sql_runner.run_sql, tables)
            timestamps_text = await sample_timestamp_columns(state.sql_runner.run_sql, tables)

            # Step 3: Call LLM to generate documentation
            yield _sse("status", {"step": "generating", "message": "Generating documentation..."})
            system_prompt, user_msg = build_generation_context(
                tables,
                state.sql_dialect,
                samples_text,
                user_description=user_description,
                timestamps_text=timestamps_text,
            )

            full_text = ""
            async with aclosing(
                state.llm_client.stream_message(
                    model=state.model,
                    system=system_prompt,
                    messages=[{"role": "user", "content": user_msg}],
                    tools=[],
                    max_tokens=state.max_output_tokens,
                )
            ) as stream:
                async for item in stream:
                    if isinstance(item, str):
                        full_text += item
                        yield _sse("token", {"text": item})

            # Step 4: Parse and write files
            yield _sse("status", {"step": "writing", "message": "Writing project files..."})
            schema_content, queries_content = parse_generation_response(full_text)

            project_dir_path = Path(saved_path)
            files_written = []
            if schema_content:
                (project_dir_path / "schema_description.md").write_text(
                    schema_content + "\n", encoding="utf-8"
                )
                files_written.append("schema_description.md")
            if queries_content:
                (project_dir_path / "queries.yaml").write_text(
                    queries_content + "\n", encoding="utf-8"
                )
                files_written.append("queries.yaml")
            measures_file = await _write_measure_overrides_scaffold(
                saved_path,
                state.schema_info,
                state.sql_runner,
            )
            if measures_file:
                files_written.append(measures_file)

            # Step 5: Load the project
            yield _sse("status", {"step": "loading", "message": "Loading project..."})
            await load_project(saved_path, state)

            yield _sse(
                "done",
                {
                    "path": saved_path,
                    "name": project_name or Path(saved_path).name,
                    "files": files_written,
                },
            )

        except Exception as e:
            logger.exception("Generate project error")
            yield _sse("error", {"error": str(e)})

    return StreamingResponse(generate(), media_type="text/event-stream")


def _sse(event: str, data: dict) -> str:
    """Format a single SSE event."""
    return f"event: {event}\ndata: {json.dumps(data)}\n\n"


@app.get("/api/preview/{table_name}")
async def preview_table(table_name: str, state: AppState = Depends(get_state)):
    """Return an HTML table preview of the first 10 rows."""
    valid_names = {t["name"] for t in state.schema_info}
    if table_name not in valid_names:
        return {"html": None, "error": "Unknown table"}
    if state.sql_runner is None:
        return {"html": None, "error": "Database not connected"}
    try:
        cache_key = f"preview:{table_name}"
        cached = state.get_insight_cache(cache_key)
        if cached is not None:
            logger.debug(f"[insight-cache] HIT {cache_key}")
            return {"html": cached, "cached": True}

        df = await state.sql_runner.run_sql(f'SELECT * FROM "{table_name}" LIMIT 10')
        html = df_to_html_table(df, max_rows=10)
        state.put_insight_cache(cache_key, html)
        logger.debug(f"[insight-cache] STORED {cache_key}")
        return {"html": html, "cached": False}
    except Exception as e:
        logger.debug(f"Preview error: {e}")
        return {"html": None, "error": str(e)}


@app.get("/api/column-stats/{table_name}/{column_name}")
async def column_stats(table_name: str, column_name: str, state: AppState = Depends(get_state)):  # noqa: C901
    """Return basic statistics for a column."""
    valid_tables = {t["name"] for t in state.schema_info}
    if table_name not in valid_tables:
        return {"stats": None, "error": "Unknown table"}

    table_info = next((t for t in state.schema_info if t["name"] == table_name), None)
    if not table_info:
        return {"stats": None, "error": "Unknown table"}

    valid_cols = {c["name"] for c in table_info["columns"]}
    if column_name not in valid_cols:
        return {"stats": None, "error": "Unknown column"}

    if state.sql_runner is None:
        return {"stats": None, "error": "Database not connected"}

    col_info = next(c for c in table_info["columns"] if c["name"] == column_name)
    try:
        cache_key = f"column-stats:{table_name}.{column_name}"
        cached = state.get_insight_cache(cache_key)
        if cached is not None:
            logger.debug(f"[insight-cache] HIT {cache_key}")
            return {"stats": cached, "cached": True}

        dtype = col_info["dtype"].lower()
        is_numeric = any(
            t in dtype for t in ("int", "float", "double", "decimal", "numeric", "real")
        )
        if is_numeric:
            if state.sql_dialect == "sqlite":
                avg_expr = f'ROUND(AVG("{column_name}"), 2)'
            else:
                avg_expr = f'ROUND(AVG("{column_name}")::NUMERIC, 2)'
            sql = (
                f'SELECT COUNT(DISTINCT "{column_name}") AS distinct_count, '
                f'SUM(CASE WHEN "{column_name}" IS NULL THEN 1 ELSE 0 END) AS null_count, '
                f'MIN("{column_name}") AS min_val, MAX("{column_name}") AS max_val, '
                f"{avg_expr} AS avg_val "
                f'FROM "{table_name}"'
            )
        else:
            sql = (
                f'SELECT COUNT(DISTINCT "{column_name}") AS distinct_count, '
                f'SUM(CASE WHEN "{column_name}" IS NULL THEN 1 ELSE 0 END) AS null_count, '
                f'MIN("{column_name}") AS min_val, MAX("{column_name}") AS max_val '
                f'FROM "{table_name}"'
            )
        df = await state.sql_runner.run_sql(sql)
        row = df.iloc[0]
        stats: dict[str, Any] = {
            "distinct": int(row["distinct_count"]),
            "nulls": int(row["null_count"]),
            "min": None if pd.isna(row["min_val"]) else row["min_val"],
            "max": None if pd.isna(row["max_val"]) else row["max_val"],
        }
        if is_numeric and "avg_val" in row.index:
            stats["avg"] = None if pd.isna(row["avg_val"]) else float(row["avg_val"])
        for k, v in stats.items():
            if hasattr(v, "item"):
                stats[k] = v.item()
            elif hasattr(v, "isoformat"):
                stats[k] = str(v)
        state.put_insight_cache(cache_key, stats)
        logger.debug(f"[insight-cache] STORED {cache_key}")
        return {"stats": stats, "cached": False}
    except Exception as e:
        logger.debug(f"Column stats error: {e}")
        return {"stats": None, "error": str(e)}


@app.get("/api/query-log")
async def get_query_log(n: int = 50, state: AppState = Depends(get_state)):
    """Return recent query log entries."""
    if state.query_logger is None:
        return {"entries": []}
    return {"entries": await asyncio.to_thread(state.query_logger.read_recent, n)}


@app.post("/api/sql-execute")
async def sql_execute(request: Request, state: AppState = Depends(get_state)):
    """Execute user-authored SQL from the SQL editor page."""
    body = await request.json()
    sql = str(body.get("sql") or "").strip()
    session_id = str(body.get("session_id") or "")
    if not sql:
        return {"html": None, "row_count": 0, "elapsed_ms": 0.0, "error": "SQL is empty"}
    if state.sql_runner is None:
        return {"html": None, "row_count": 0, "elapsed_ms": 0.0, "error": "Database not connected"}

    started = time.perf_counter()
    try:
        df = await state.sql_runner.run_sql(sql)
    except Exception as e:
        elapsed = (time.perf_counter() - started) * 1000
        if state.query_logger is not None:
            await asyncio.to_thread(
                state.query_logger.log,
                session_id=session_id,
                user_question="(SQL editor)",
                tool="sql_editor",
                sql=sql,
                execution_time_ms=elapsed,
                error=str(e),
            )
        return {"html": None, "row_count": 0, "elapsed_ms": elapsed, "error": str(e)}
    elapsed = (time.perf_counter() - started) * 1000
    if state.query_logger is not None:
        await asyncio.to_thread(
            state.query_logger.log,
            session_id=session_id,
            user_question="(SQL editor)",
            tool="sql_editor",
            sql=sql,
            execution_time_ms=elapsed,
            row_count=int(len(df)),
            column_count=int(len(df.columns)),
        )
    return {
        "html": df_to_html_table(df),
        "row_count": int(len(df)),
        "elapsed_ms": elapsed,
        "error": None,
    }


@app.post("/api/sql-validate")
async def sql_validate(request: Request, state: AppState = Depends(get_state)):
    """Validate user-authored SQL with sqlglot (table refs + parse check)."""
    body = await request.json()
    sql = str(body.get("sql") or "").strip()
    if not sql:
        return {"valid": True, "errors": []}
    schema_map = build_schema_map(state.schema_info)
    result = validate_sql(
        sql,
        schema_map,
        dialect=state.sql_dialect,
        measure_rules=state.measure_rules or None,
    )
    return {"valid": result.valid, "errors": result.errors}


@app.post("/api/sql-format")
async def sql_format(request: Request, state: AppState = Depends(get_state)):
    """Pretty-print user-authored SQL with sqlglot."""
    body = await request.json()
    sql = str(body.get("sql") or "")
    if not sql.strip():
        return {"formatted": sql, "error": None}
    try:
        import sqlglot

        statements = sqlglot.transpile(
            sql,
            read=state.sql_dialect,
            write=state.sql_dialect,
            pretty=True,
        )
        formatted = ";\n\n".join(statements)
        return {"formatted": formatted, "error": None}
    except Exception as e:
        return {"formatted": sql, "error": str(e)}


# ---------------------------------------------------------------------------
# Tidy review endpoints
# ---------------------------------------------------------------------------
#
# Five endpoints back the per-table Tidy drawer in the UI. They mirror the
# pieces of ``datasight tidy review`` that map to the drawer's flow:
#
# - GET  /api/tidy/detect     — Synchronous, returns the deterministic
#   detector's hits as JSON. Cheap and instant; the drawer fires this on
#   open so users see something immediately without paying for a model
#   call.
# - POST /api/tidy/propose    — SSE stream that runs the LLM advisor.
#   Emits ``llm_started`` → ``llm_proposals`` → ``done`` (or
#   ``llm_error``). Caller-driven: only fires when the user clicks Run
#   agent in the drawer.
# - POST /api/tidy/preview    — Run the proposal's reshape SQL with
#   LIMIT 50 on a read-only connection so the user can sanity-check the
#   long form before applying. No DDL.
# - POST /api/tidy/render-sql — Re-build the reshape DDL from the
#   current edits + view/table mode, used by the Show SQL panel so the
#   displayed DDL stays accurate as the user tweaks fields.
# - POST /api/tidy/apply      — Materialize the long form, verify the row
#   count, optionally reshape the source via SourceDisposition, sync
#   schema.yaml, and re-introspect so the sidebar reflects the new objects.
#
# All endpoints reject non-DuckDB modes — ``apply_proposal`` opens a
# writable DuckDB connection, and the deterministic builders emit
# DuckDB-specific DDL.


def _tidy_select_body(suggestion: Any) -> str:
    """Extract the SELECT body from a tidy CREATE OR REPLACE ... AS <body>; DDL.

    The reshape DDL produced by ``TidySuggestion.build_sql`` always wraps a
    plain SELECT in ``CREATE OR REPLACE TABLE|VIEW <name> AS\\n<body>;``.
    For preview we want just the body so it can run on a read-only
    connection without materializing the target.
    """
    ddl = suggestion.build_sql("table")
    match = re.search(r'CREATE OR REPLACE (?:TABLE|VIEW) "[^"]+" AS\n', ddl)
    if not match:
        msg = "Could not extract SELECT body from reshape DDL"
        raise ValueError(msg)
    body = ddl[match.end() :].rstrip()
    if body.endswith(";"):
        body = body[:-1]
    return body


def _serialize_tidy_suggestion(s: Any) -> dict[str, Any]:
    """Add ``preview_sql`` and reshape DDL variants to the wire shape.

    The drawer renders the SELECT for the inline SQL preview and records the
    full DDL for the eventual apply, so emitting both up front lets the UI
    avoid a separate round trip.
    """
    payload = s.to_dict()
    try:
        payload["preview_sql"] = _tidy_select_body(s)
    except ValueError:
        payload["preview_sql"] = ""
    payload["reshape_sql_view"] = s.build_sql("view")
    payload["reshape_sql_table"] = s.build_sql("table")
    return payload


def _sse_error(message: str) -> "StreamingResponse":
    """Return an SSE stream containing a single error event."""
    payload = json.dumps({"error": message})
    return StreamingResponse(
        iter([f"event: error\ndata: {payload}\n\n"]),
        media_type="text/event-stream",
    )


@app.get("/api/tidy/detect")
async def tidy_detect(table: str = "", state: AppState = Depends(get_state)):
    """Return deterministic tidy proposals for one table — no LLM call.

    Cheap, schema-only, instant. The Tidy drawer hits this on open so the
    user sees regex-detected candidates immediately. The LLM advisor fires
    only when the user clicks "Run agent", which calls
    :func:`tidy_propose`.
    """
    if state.sql_runner is None or not state.schema_info:
        return {"proposals": [], "error": "No dataset loaded"}
    if state.sql_dialect != "duckdb":
        return {"proposals": [], "error": "Tidy review requires DuckDB"}
    table_name = table.strip()
    if not table_name:
        return {"proposals": [], "error": "Missing 'table' parameter"}

    table_info = next((t for t in state.schema_info if t["name"] == table_name), None)
    if table_info is None:
        return {"proposals": [], "error": f"Table {table_name!r} not found"}

    deterministic = _detect_period_groups(table_info)
    return {
        "proposals": [_serialize_tidy_suggestion(s) for s in deterministic],
        "error": None,
    }


@app.post("/api/tidy/propose")
async def tidy_propose(request: Request, state: AppState = Depends(get_state)):  # noqa: C901
    """Stream LLM-augmented tidy proposals for one table.

    Body: ``{table: str, sample_rows?: int}``. ``sample_rows > 0`` opts the
    user into sending N values per LLM call (off by default — values go
    over the network).

    Deterministic detector hits are not emitted here — the drawer fetches
    those separately via :func:`tidy_detect` so the LLM call only fires on
    explicit user opt-in.
    """
    body = await request.json()
    table = str(body.get("table") or "").strip()
    try:
        sample_rows = max(0, int(body.get("sample_rows") or 0))
    except (TypeError, ValueError):
        sample_rows = 0

    if state.sql_runner is None or not state.schema_info:
        return _sse_error("No dataset loaded")
    if state.sql_dialect != "duckdb":
        return _sse_error("Tidy review requires DuckDB")
    if not table:
        return _sse_error("Missing 'table' parameter")

    table_info = next((t for t in state.schema_info if t["name"] == table), None)
    if table_info is None:
        return _sse_error(f"Table {table!r} not found")

    async def generate():
        try:
            if state.llm_client is None:
                yield 'event: error\ndata: {"error":"LLM not initialized"}\n\n'
                return

            samples: dict[str, list[dict[str, Any]]] | None = None
            if sample_rows > 0:
                assert state.sql_runner is not None
                df = await state.sql_runner.run_sql(f'SELECT * FROM "{table}" LIMIT {sample_rows}')
                samples = {table: df.to_dict(orient="records")}

            schema_subset = [table_info]
            tidy_data = analyze_tidy_patterns(schema_subset)
            deterministic_hits = tidy_data["suggestions"]

            yield "event: llm_started\ndata: {}\n\n"
            try:
                result = await propose_reshapes(
                    state.llm_client,
                    model=state.model,
                    schema_info=schema_subset,
                    deterministic_hits=deterministic_hits,
                    samples=samples,
                )
            except Exception as exc:
                logger.exception("Tidy LLM proposal failed")
                yield (f"event: llm_error\ndata: {json.dumps({'error': str(exc)})}\n\n")
                yield "event: done\ndata: {}\n\n"
                return

            yield (
                "event: llm_proposals\n"
                f"data: {json.dumps({'proposals': [_serialize_tidy_suggestion(s) for s in result.suggestions], 'parse_warnings': list(result.parse_warnings)})}\n\n"
            )
            yield "event: done\ndata: {}\n\n"
        except Exception as exc:
            logger.exception("Tidy propose error")
            yield f"event: error\ndata: {json.dumps({'error': str(exc)})}\n\n"

    return StreamingResponse(generate(), media_type="text/event-stream")


@app.post("/api/tidy/preview")
async def tidy_preview(request: Request, state: AppState = Depends(get_state)):
    """Sample 50 rows of the proposed long form without materializing it."""
    body = await request.json()
    proposal_dict = body.get("proposal") or {}

    if state.sql_runner is None:
        return {"html": None, "row_count": 0, "error": "Database not connected"}
    if state.sql_dialect != "duckdb":
        return {"html": None, "row_count": 0, "error": "Tidy review requires DuckDB"}

    try:
        suggestion = _parse_proposal(proposal_dict, index=0)
    except ValueError as exc:
        return {"html": None, "row_count": 0, "error": f"Invalid proposal: {exc}"}

    # Re-run the schema cross-check, but ignore the target-name collision
    # rule — preview doesn't materialize the target, so a same-named existing
    # object is fine here. Apply still enforces the rule.
    problems = [
        p
        for p in validate_against_schema(suggestion, state.schema_info)
        if "would collide" not in p and "already exists" not in p
    ]
    if problems:
        return {"html": None, "row_count": 0, "error": "; ".join(problems)}

    try:
        select_body = _tidy_select_body(suggestion)
    except ValueError as exc:
        return {"html": None, "row_count": 0, "error": str(exc)}

    sample_sql = f"SELECT * FROM (\n{select_body}\n) _tidy_preview LIMIT 50"
    try:
        df = await state.sql_runner.run_sql(sample_sql)
    except Exception as exc:
        return {"html": None, "row_count": 0, "error": str(exc)}

    return {
        "html": df_to_html_table(df),
        "row_count": int(len(df)),
        "error": None,
    }


@app.post("/api/tidy/render-sql")
async def tidy_render_sql(request: Request, state: AppState = Depends(get_state)):
    """Render the reshape DDL for a proposal in the requested mode.

    The drawer shows pre-baked ``reshape_sql_view`` / ``reshape_sql_table``
    on the proposal payload, but those are frozen at detect time and don't
    reflect user edits (target name, value column, id columns,
    include_nulls). This endpoint re-runs the builder against the current
    proposal so the Show SQL panel stays accurate as the user tweaks
    fields and toggles ``view`` vs ``table``.
    """
    body = await request.json()
    proposal_dict = body.get("proposal") or {}
    mode = str(body.get("mode") or "view")
    if mode not in ("view", "table"):
        return {"sql": "", "error": f"mode must be 'view' or 'table', got {mode!r}"}
    try:
        suggestion = _parse_proposal(proposal_dict, index=0)
    except ValueError as exc:
        return {"sql": "", "error": f"Invalid proposal: {exc}"}
    return {"sql": suggestion.build_sql(mode), "error": None}


@app.post("/api/tidy/apply")
async def tidy_apply(request: Request, state: AppState = Depends(get_state)):  # noqa: C901
    """Apply one tidy proposal and refresh schema state.

    Mirrors ``datasight tidy review --apply-all`` for a single proposal:
    swap the read-only runner for a writable connection, run the reshape +
    optional source disposition under one transaction, then reopen the
    runner read-only and re-introspect.
    """
    body = await request.json()
    proposal_dict = body.get("proposal") or {}
    mode = str(body.get("mode") or "view")
    disposition_in = body.get("disposition") or {"mode": "keep"}

    if state.sql_runner is None:
        return {"success": False, "error": "Database not connected"}
    if state.sql_dialect != "duckdb":
        return {"success": False, "error": "Tidy review requires DuckDB"}
    if mode not in ("view", "table"):
        return {
            "success": False,
            "error": f"mode must be 'view' or 'table', got {mode!r}",
        }

    try:
        suggestion = _parse_proposal(proposal_dict, index=0)
    except ValueError as exc:
        return {"success": False, "error": f"Invalid proposal: {exc}"}

    disp_mode = str(disposition_in.get("mode") or "keep")
    if disp_mode not in ("keep", "rename", "replace", "drop"):
        return {
            "success": False,
            "error": (
                "disposition.mode must be 'keep', 'rename', 'replace', or "
                f"'drop', got {disp_mode!r}"
            ),
        }
    new_name = disposition_in.get("new_name") or None
    if disp_mode == "rename" and not new_name:
        return {
            "success": False,
            "error": "disposition.new_name is required when mode == 'rename'",
        }
    # Mirror the safety rule from apply_proposal: only ``keep`` is safe in
    # view mode. rename/replace/drop all touch the source, which a view
    # references by name — the long-form view would dangle (or, for
    # replace, infinitely self-reference after the rename-into-source-slot).
    if mode == "view" and disp_mode != "keep":
        return {
            "success": False,
            "error": (
                f"disposition '{disp_mode}' requires mode='table'. A view "
                "references its source by name, so modifying the source "
                "would leave the long-form view dangling."
            ),
        }

    # disp_mode is constrained above; cast for ty's narrowing (Literal type).
    from typing import cast as _cast

    disposition = SourceDisposition(mode=_cast(Any, disp_mode), new_name=new_name)

    problems = validate_against_schema(suggestion, state.schema_info)
    if problems:
        return {
            "success": False,
            "error": "Plan failed schema cross-check: " + "; ".join(problems),
        }

    from datasight.runner import DuckDBRunner

    runner = state.sql_runner
    if isinstance(runner, CachingSqlRunner):
        runner = runner._inner
    if not isinstance(runner, DuckDBRunner):
        return {
            "success": False,
            "error": "Tidy apply requires a project DuckDB runner",
        }

    db_path = runner._database_path

    async with state.state_lock:
        # Snapshot the pre-apply schema so a follow-up grounding-repair
        # call can show the LLM both old and new shapes. Without an
        # explicit snapshot the repair prompt degenerates to "regenerate
        # from scratch" and loses any human customizations in the
        # grounding files. Stashed on AppState because grounding repair
        # runs as a separate request (the LLM call is too slow to block
        # the apply response). Capture this under the lock so a
        # concurrent project switch can't desync the snapshot from the
        # DB the apply is about to mutate.
        old_schema: dict[str, set[str]] = {
            t["name"]: {c["name"] for c in t["columns"]} for t in state.schema_info
        }
        state.pre_tidy_schema = old_schema
        # Persist alongside the in-memory snapshot so the user can retry
        # grounding repair after a server restart, or run it from the
        # CLI against this same baseline. Best-effort: a write failure
        # here shouldn't block the apply itself (the in-memory copy
        # still works for the immediate banner flow).
        if state.project_dir and not state.is_ephemeral:
            try:
                write_snapshot(state.project_dir, old_schema)
            except OSError as exc:
                logger.warning(f"grounding snapshot write failed: {exc}")

        # Cached DataFrames can keep DuckDB buffers alive and block the
        # read-write reopen of the same file; drop them before closing.
        # See /api/add-files for the same dance.
        state.clear_sql_cache()
        runner.close()
        import gc

        gc.collect()

        import duckdb as _duckdb

        write_conn = _duckdb.connect(db_path, read_only=False)
        try:
            try:
                result = await asyncio.to_thread(
                    apply_proposal,
                    write_conn,
                    suggestion,
                    mode=mode,
                    source_disposition=disposition,
                    dry_run=False,
                )
            except Exception as exc:
                logger.exception("Tidy apply failed")
                try:
                    write_conn.close()
                except Exception:
                    # The apply already failed; swallow any close-time
                    # error so it doesn't mask the original cause. The
                    # finally block below still restores the read-only
                    # runner.
                    pass
                runner._connect()
                return {"success": False, "error": str(exc)}
            try:
                write_conn.close()
            except Exception:
                # Best-effort close on the happy path. A close-time
                # error here is non-fatal — the apply already committed
                # — so we drop it rather than poison the response.
                pass
        finally:
            # Always restore the read-only runner so subsequent requests work
            # even if the apply errored out before write_conn.close().
            if runner._conn is None:
                runner._connect()

        # Sync schema.yaml. Pass create_if_absent=True so projects without
        # an existing allowlist still get the long-form table persisted —
        # the user clicked Apply, so the reshape should survive a restart.
        # The CLI keeps the no-op-when-absent default. Failures are logged
        # but don't fail the request: the database mutation already
        # succeeded.
        if state.project_dir:
            try:
                update_schema_yaml_for_apply(
                    state.project_dir,
                    source_table=suggestion.table,
                    target_table=suggestion.target_object_name,
                    disposition_mode=result.source_disposition,
                    rename_to=result.source_renamed_to,
                    create_if_absent=True,
                )
            except OSError as exc:
                logger.warning(f"schema.yaml not updated: {exc}")
            # Same for measures.yaml: drop entries whose columns no
            # longer exist after the reshape and seed a stub for the new
            # value column.
            try:
                update_measures_yaml_for_apply(
                    state.project_dir,
                    suggestion=suggestion,
                    result=result,
                    create_if_absent=True,
                )
            except OSError as exc:
                logger.warning(f"measures.yaml not updated: {exc}")

        # Re-introspect so the schema sidebar reflects the new long-form
        # object (and any rename/drop of the source).
        tables = await introspect_schema(state.sql_runner.run_sql, runner=state.sql_runner)
        state.schema_info = [
            {
                "name": t.name,
                "row_count": t.row_count,
                "columns": [
                    {"name": c.name, "dtype": c.dtype, "nullable": c.nullable} for c in t.columns
                ],
            }
            for t in tables
        ]

        # Grounding drift check: fast, static. When the schema actually
        # changed, scan queries.yaml / schema_description.md /
        # time_series.yaml for stale references so the UI can prompt the
        # user to run grounding repair as a separate, slow step. The LLM
        # rewrite happens in /api/tidy/grounding/repair — keeping it out
        # of the apply path so the response returns immediately.
        grounding_drift: dict[str, Any] | None = None
        new_schema: dict[str, set[str]] = {
            t["name"]: {c["name"] for c in t["columns"]} for t in state.schema_info
        }
        if state.project_dir and new_schema != old_schema and not state.is_ephemeral:
            grounding_drift = _summarize_grounding_drift(
                project_dir=state.project_dir,
                db_path=db_path,
                new_schema=new_schema,
            )

        state.schema_text = format_schema_context(
            tables,
            user_description=None if state.is_ephemeral else _load_user_description(state),
        )
        state.schema_map = build_schema_map(state.schema_info)
        state.rebuild_system_prompt()

    return {
        "success": True,
        "result": result.to_dict(),
        "schema_info": state.schema_info,
        "grounding_drift": grounding_drift,
    }


def _summarize_grounding_drift(
    *,
    project_dir: str,
    db_path: str,
    new_schema: dict[str, set[str]],
) -> dict[str, Any]:
    """Run the static drift check and return a summary for the UI banner.

    Fast: just reads the project's grounding YAML/markdown files and
    cross-references them against ``new_schema``. Used by ``tidy_apply``
    so the response can tell the client whether to prompt the user for
    grounding repair.
    """
    import duckdb as _duckdb

    try:
        ro = _duckdb.connect(db_path, read_only=True)
        try:
            enum_values = build_enum_values_sync(ro, new_schema)
        finally:
            ro.close()
    except Exception:  # noqa: BLE001
        enum_values = set()

    drift = check_grounding_drift(Path(project_dir), new_schema, enum_values=enum_values)
    return {
        "needs_repair": not drift.is_clean,
        "drift_items": len(drift.items),
    }


async def _run_grounding_repair(  # noqa: C901
    *,
    project_dir: str,
    db_path: str,
    old_schema: dict[str, set[str]],
    new_schema: dict[str, set[str]],
    llm_client: LLMClient,
    model: str,
    run_sql,
) -> dict[str, Any]:
    """Run the LLM grounding repair and atomically write changed files.

    Returns a structured summary the API caller can render in the UI:

    - ``drift_items``: how many unresolved references the static check found
    - ``files_written``: paths that were rewritten and accepted
    - ``applied``: True iff at least one file was successfully written
    - ``validation_errors``: per-file SQL execution errors when the LLM's
      proposal still didn't validate after retries (empty on success)
    - ``error``: top-level exception message when the flow itself crashed
    """
    import duckdb as _duckdb

    try:
        ro = _duckdb.connect(db_path, read_only=True)
        try:
            enum_values = build_enum_values_sync(ro, new_schema)
        finally:
            ro.close()
    except Exception:  # noqa: BLE001
        enum_values = set()

    drift = check_grounding_drift(Path(project_dir), new_schema, enum_values=enum_values)
    if drift.is_clean:
        return {
            "drift_items": 0,
            "files_written": [],
            "applied": False,
            "skipped": "no_drift",
        }

    try:
        result = await repair_grounding(
            Path(project_dir),
            old_schema,
            new_schema,
            drift,
            llm_client=llm_client,
            model=model,
            run_sql=run_sql,
        )
    except Exception:  # noqa: BLE001
        logger.exception("Grounding repair LLM call failed")
        return {
            "drift_items": len(drift.items),
            "files_written": [],
            "applied": False,
            "error": "Grounding repair failed; see server logs for details.",
        }

    if not result.any_changes:
        return {
            "drift_items": len(drift.items),
            "files_written": [],
            "applied": False,
            "skipped": "no_llm_changes",
        }
    if not result.overall_ok:
        validation_errors = [
            f"{f.name}: {err}" for f in result.files for err in f.validation_errors
        ]
        return {
            "drift_items": len(drift.items),
            "files_written": [],
            "applied": False,
            "validation_errors": validation_errors,
        }

    try:
        written = write_repair_atomic(result, Path(project_dir))
    except OSError:
        logger.exception("Grounding repair atomic write failed")
        return {
            "drift_items": len(drift.items),
            "files_written": [],
            "applied": False,
            "error": "Failed to write repaired grounding files; see server logs for details.",
        }
    return {
        "drift_items": len(drift.items),
        "files_written": [p.name for p in written],
        "applied": True,
    }


@app.post("/api/tidy/grounding/repair")
async def tidy_grounding_repair(state: AppState = Depends(get_state)):
    """Run the slow LLM grounding repair triggered by the user post-apply.

    Split out from ``tidy_apply`` so the apply response can return
    immediately. The client calls this endpoint after seeing
    ``grounding_drift.needs_repair`` in the apply response. Reads the
    pre-tidy schema snapshot stashed on AppState during the apply.
    """
    from datasight.runner import DuckDBRunner

    # Snapshot the inputs we need under ``state_lock`` so a concurrent
    # project switch can't hand us a mix of fields from before and after
    # the swap. ``project_dir_snapshot`` is the guard — if it differs
    # when we re-acquire the lock after the LLM call, the user switched
    # projects mid-flight and we must not touch the new project's state.
    # The lock is released before the slow LLM/validation/write work so
    # other state-level operations aren't blocked for minutes.
    async with state.state_lock:
        if not state.project_loaded or not state.project_dir:
            return {"success": False, "error": "No project loaded"}
        if state.is_ephemeral:
            return {
                "success": False,
                "error": "Grounding repair not supported in explore sessions",
            }
        if state.llm_client is None or not state.model:
            return {"success": False, "error": "LLM client not configured"}
        if state.sql_runner is None:
            return {"success": False, "error": "No SQL runner available"}
        # Prefer the in-memory snapshot from the current server's apply,
        # but fall back to the on-disk snapshot so the user can retry
        # repair after a restart (or after the LLM call timed out and
        # nothing was written). The CLI's `datasight grounding repair`
        # reads the same file — they're interchangeable baselines.
        old_schema = state.pre_tidy_schema
        if old_schema is None:
            old_schema = read_snapshot(state.project_dir)
        if old_schema is None:
            return {
                "success": False,
                "error": (
                    "No pre-tidy schema snapshot available. Run a tidy apply "
                    "first, or use `datasight grounding repair --from-csv ...` "
                    "to supply a baseline from a source CSV."
                ),
            }

        runner = state.sql_runner
        if isinstance(runner, CachingSqlRunner):
            runner = runner._inner
        if not isinstance(runner, DuckDBRunner):
            return {
                "success": False,
                "error": "Grounding repair requires a project DuckDB runner",
            }
        db_path = runner._database_path

        new_schema: dict[str, set[str]] = {
            t["name"]: {c["name"] for c in t["columns"]} for t in state.schema_info
        }

        project_dir_snapshot = state.project_dir
        llm_client = state.llm_client
        model = state.model
        run_sql = state.sql_runner.run_sql

    # Run the slow LLM + validation + write outside ``state_lock`` so
    # other state-level operations (project load/unload, settings
    # updates, tidy apply) aren't blocked for the minutes a local model
    # can take. The repair itself only touches grounding files on disk;
    # it doesn't mutate AppState.
    summary = await _run_grounding_repair(
        project_dir=project_dir_snapshot,
        db_path=db_path,
        old_schema=old_schema,
        new_schema=new_schema,
        llm_client=llm_client,
        model=model,
        run_sql=run_sql,
    )

    # Re-acquire the lock only for the small critical section that
    # mutates AppState. Guard against a concurrent project switch: if
    # the loaded project changed while the LLM ran, the schema we
    # rebuilt no longer matches what's loaded — drop the mutation.
    async with state.state_lock:
        if (
            summary.get("applied")
            and state.project_loaded
            and state.project_dir == project_dir_snapshot
            and state.sql_runner is not None
        ):
            # Re-introspect so the prompt + map reflect any DB-side
            # changes (the repair itself only rewrites grounding files,
            # so in the common case this matches the existing
            # schema_info — but we don't want to rely on that
            # invariant). Update schema_info first, then build the map
            # from it, so schema_text and schema_map can't desync.
            # Mirrors the assignment order in tidy_apply.
            tables = await introspect_schema(state.sql_runner.run_sql, runner=state.sql_runner)
            state.schema_info = [
                {
                    "name": t.name,
                    "row_count": t.row_count,
                    "columns": [
                        {"name": c.name, "dtype": c.dtype, "nullable": c.nullable}
                        for c in t.columns
                    ],
                }
                for t in tables
            ]
            state.schema_text = format_schema_context(
                tables,
                user_description=_load_user_description(state),
            )
            state.schema_map = build_schema_map(state.schema_info)
            state.rebuild_system_prompt()
            # Snapshot is consumed — clear it so a stale one can't shadow
            # a future apply.
            state.pre_tidy_schema = None

    return {"success": True, "grounding_repair": summary}


@app.get("/api/grounding/status")
async def grounding_status(state: AppState = Depends(get_state)):
    """Static grounding-drift summary for the always-on header pill.

    The header pill polls this on project load so the user sees
    "grounding stale" any time the files are out of sync — not only
    after they just ran an apply. Static check, no LLM, fast.

    Returns ``{available: false}`` for sessions where the check
    doesn't apply (no project loaded, ephemeral, non-DuckDB) so the
    UI can hide the pill rather than showing a confusing error.
    """
    if not state.project_loaded or not state.project_dir or state.is_ephemeral:
        return {"available": False, "reason": "no_project"}
    if state.sql_runner is None:
        return {"available": False, "reason": "no_runner"}

    from datasight.runner import DuckDBRunner

    runner = state.sql_runner
    if isinstance(runner, CachingSqlRunner):
        runner = runner._inner
    if not isinstance(runner, DuckDBRunner):
        return {"available": False, "reason": "non_duckdb"}
    db_path = runner._database_path

    new_schema: dict[str, set[str]] = {
        t["name"]: {c["name"] for c in t["columns"]} for t in state.schema_info
    }
    summary = _summarize_grounding_drift(
        project_dir=state.project_dir,
        db_path=db_path,
        new_schema=new_schema,
    )
    # Tell the UI whether a snapshot exists so the pill can choose
    # whether to enable the repair button — without one, the user has
    # to use the CLI's ``--from-csv`` fallback.
    has_snapshot = (
        state.pre_tidy_schema is not None or read_snapshot(state.project_dir) is not None
    )
    return {
        "available": True,
        "needs_repair": summary["needs_repair"],
        "drift_items": summary["drift_items"],
        "has_snapshot": has_snapshot,
    }


@app.get("/api/measures/editor")
async def get_measure_overrides_editor(state: AppState = Depends(get_state)):
    """Return editable measure override YAML for the active project."""
    if not state.project_loaded or not state.project_dir or state.sql_runner is None:
        return {"ok": False, "error": "No project loaded"}

    path = Path(state.project_dir) / "measures.yaml"
    if path.exists():
        return {"ok": True, "text": path.read_text(encoding="utf-8"), "path": str(path)}

    measure_data = await build_measure_overview(
        state.schema_info,
        state.sql_runner.run_sql,
        load_measure_overrides(None, state.project_dir),
    )
    return {
        "ok": True,
        "text": format_measure_overrides_yaml(measure_data),
        "path": str(path),
        "generated": True,
    }


@app.get("/api/measures/editor/catalog")
async def get_measure_overrides_catalog(state: AppState = Depends(get_state)):
    """Return inferred measure metadata for the structured override editor."""
    if not state.project_loaded or not state.project_dir or state.sql_runner is None:
        return {"ok": False, "error": "No project loaded", "measures": []}

    measure_data = await build_measure_overview(
        state.schema_info,
        state.sql_runner.run_sql,
        load_measure_overrides(None, state.project_dir),
    )
    return {"ok": True, "measures": measure_data.get("measures", [])}


@app.post("/api/measures/editor/validate")
async def validate_measure_overrides_editor(
    request: Request, state: AppState = Depends(get_state)
):
    """Validate measure override YAML for the active project."""
    if not state.project_loaded or not state.project_dir:
        return {"ok": False, "error": "No project loaded", "errors": ["No project loaded"]}

    body = await request.json()
    text = str(body.get("text") or "")
    try:
        parsed = yaml.safe_load(text) if text.strip() else []
    except yaml.YAMLError as exc:
        return {"ok": False, "errors": [f"Invalid YAML: {exc}"], "warnings": []}

    if parsed is not None and not isinstance(parsed, list):
        return {
            "ok": False,
            "errors": ["measures.yaml must contain a YAML list."],
            "warnings": [],
        }

    entries = parsed or []
    errors, warnings = _validate_measure_override_entries(entries, state.schema_info)
    return {"ok": not errors, "errors": errors, "warnings": warnings}


@app.post("/api/measures/editor/upsert")
async def upsert_measure_override_editor(request: Request, state: AppState = Depends(get_state)):  # noqa: C901
    """Upsert a single measure override entry into the current editor text."""
    if not state.project_loaded or not state.project_dir:
        return {"ok": False, "error": "No project loaded"}

    body = await request.json()
    text = str(body.get("text") or "")
    try:
        parsed = yaml.safe_load(text) if text.strip() else []
    except yaml.YAMLError as exc:
        return {"ok": False, "error": f"Invalid YAML: {exc}"}
    if parsed is not None and not isinstance(parsed, list):
        return {"ok": False, "error": "measures.yaml must contain a YAML list."}

    table_name = str(body.get("table") or "").strip()
    column_name = str(body.get("column") or "").strip()
    measure_name = str(body.get("name") or "").strip()
    expression = str(body.get("expression") or body.get("sql_expression") or "").strip()
    if not table_name:
        return {"ok": False, "error": "Table is required."}
    if not column_name and not (measure_name and expression):
        return {
            "ok": False,
            "error": "Provide either a physical column or a calculated measure name and expression.",
        }

    entry: dict[str, Any] = {
        "table": table_name,
        "default_aggregation": str(body.get("default_aggregation") or "avg"),
        "average_strategy": str(body.get("average_strategy") or "avg"),
    }
    display_name = str(body.get("display_name") or "").strip()
    fmt = str(body.get("format") or "").strip()
    preferred_chart_types = body.get("preferred_chart_types") or []
    if column_name:
        entry["column"] = column_name
    if measure_name:
        entry["name"] = measure_name
    if expression:
        entry["expression"] = expression
    if display_name:
        entry["display_name"] = display_name
    if fmt:
        entry["format"] = fmt
    if isinstance(preferred_chart_types, list) and preferred_chart_types:
        entry["preferred_chart_types"] = [str(item) for item in preferred_chart_types if str(item)]
    weight_column = str(body.get("weight_column") or "").strip()
    if weight_column:
        entry["weight_column"] = weight_column

    existing_entries = [item for item in (parsed or []) if isinstance(item, dict)]
    updated = False
    for index, existing in enumerate(existing_entries):
        existing_name = str(existing.get("column") or existing.get("name") or "")
        target_name = column_name or measure_name
        if str(existing.get("table") or "") == table_name and existing_name == target_name:
            merged = dict(existing)
            merged.update(entry)
            if not weight_column and "weight_column" in merged:
                merged.pop("weight_column", None)
            existing_entries[index] = merged
            updated = True
            break
    if not updated:
        existing_entries.append(entry)

    errors, warnings = _validate_measure_override_entries(existing_entries, state.schema_info)
    if errors:
        return {"ok": False, "error": errors[0], "errors": errors, "warnings": warnings}

    return {
        "ok": True,
        "text": _serialize_measure_override_entries(existing_entries),
        "warnings": warnings,
    }


@app.post("/api/measures/editor")
async def save_measure_overrides_editor(request: Request, state: AppState = Depends(get_state)):
    """Save measure override YAML for the active project."""
    if not state.project_loaded or not state.project_dir:
        return {"ok": False, "error": "No project loaded"}

    body = await request.json()
    text = str(body.get("text") or "")
    try:
        parsed = yaml.safe_load(text) if text.strip() else []
    except yaml.YAMLError as exc:
        return {"ok": False, "error": f"Invalid YAML: {exc}"}
    if parsed is not None and not isinstance(parsed, list):
        return {"ok": False, "error": "measures.yaml must contain a YAML list."}

    entries = parsed or []
    errors, warnings = _validate_measure_override_entries(entries, state.schema_info)
    if errors:
        return {"ok": False, "error": errors[0], "errors": errors, "warnings": warnings}

    project_dir = state.project_dir
    path = Path(project_dir) / "measures.yaml"
    path.write_text(_normalize_measure_override_text(text), encoding="utf-8")

    async with state.state_lock:
        await load_project(project_dir, state)

    return {"ok": True, "path": str(path), "warnings": warnings}


@app.get("/api/bookmarks")
async def list_bookmarks(state: AppState = Depends(get_state)):
    """Return the caller's bookmarked queries."""
    if state.bookmarks is None:
        return {"bookmarks": []}
    return {"bookmarks": await asyncio.to_thread(state.bookmarks.list_all)}


@app.post("/api/bookmarks")
async def add_bookmark(request: Request, state: AppState = Depends(get_state)):
    """Add a bookmarked query."""
    if state.bookmarks is None:
        return {"ok": False, "error": "No project loaded"}
    body = await request.json()
    sql = body.get("sql", "").strip()
    tool = body.get("tool", "run_sql")
    name = body.get("name", "").strip()
    if not sql:
        return {"error": "sql is required"}
    bookmark = await asyncio.to_thread(state.bookmarks.add, sql, tool, name)
    return {"bookmark": bookmark}


@app.delete("/api/bookmarks/{bookmark_id}")
async def remove_bookmark(bookmark_id: int, state: AppState = Depends(get_state)):
    """Remove a bookmarked query."""
    if state.bookmarks is None:
        return {"ok": True}
    await asyncio.to_thread(state.bookmarks.delete, bookmark_id)
    return {"ok": True}


@app.delete("/api/bookmarks")
async def clear_bookmarks(state: AppState = Depends(get_state)):
    """Remove all bookmarks."""
    if state.bookmarks is None:
        return {"ok": True}
    await asyncio.to_thread(state.bookmarks.clear)
    return {"ok": True}


@app.get("/api/dashboard")
async def get_dashboard(request: Request, state: AppState = Depends(get_state)):
    """Return all dashboard items and layout settings."""
    session_id = request.query_params.get("session_id")
    if session_id and state.conversations is not None:
        try:
            conv = await asyncio.to_thread(
                state.conversations.get, validate_session_id(session_id)
            )
        except InvalidSessionIdError:
            return _empty_dashboard()
        dashboard = conv.get("dashboard")
        if isinstance(dashboard, dict):
            return {
                "items": dashboard.get("items", []),
                "columns": dashboard.get("columns", 0),
                "filters": dashboard.get("filters", []),
                "title": dashboard.get("title", "") or "",
            }
    if state.dashboard is None:
        return _empty_dashboard()
    return await asyncio.to_thread(state.dashboard.get_all)


@app.post("/api/dashboard")
async def save_dashboard(request: Request, state: AppState = Depends(get_state)):
    """Save dashboard items and layout settings."""
    if state.dashboard is None:
        return _empty_dashboard()
    body = await request.json()
    items = body.get("items", [])
    columns = body.get("columns")
    filters = body.get("filters")
    title = body.get("title")
    session_id = body.get("session_id")
    conv = None
    if session_id and state.conversations is not None:
        # Load (and ownership-check) the session before saving anything.
        try:
            conv = await asyncio.to_thread(
                state.conversations.get, validate_session_id(str(session_id))
            )
        except InvalidSessionIdError:
            pass
    result = await asyncio.to_thread(state.dashboard.save_all, items, columns, filters, title)
    if conv is not None:
        conv["dashboard"] = result
        await state.save_session(str(session_id))
    return result


@app.delete("/api/dashboard")
async def clear_dashboard(state: AppState = Depends(get_state)):
    """Clear all dashboard items."""
    if state.dashboard is None:
        return {"ok": True}
    await asyncio.to_thread(state.dashboard.clear)
    return {"ok": True}


@app.post("/api/dashboard/run-card")
async def run_dashboard_card(request: Request, state: AppState = Depends(get_state)):  # noqa: C901
    """Re-execute a dashboard card with post-aggregation result filters."""
    if state.sql_runner is None:
        return {"ok": False, "error": "SQL runner not initialized"}

    body = await request.json()
    sql = str(body.get("sql") or "").strip()
    if not sql:
        return {"ok": False, "error": "sql is required"}

    tool = str(body.get("tool") or "run_sql")
    if tool not in _SQL_TOOLS:
        return {"ok": False, "error": f"Unsupported dashboard card tool: {tool}"}

    filters = body.get("filters") or []
    if not isinstance(filters, list):
        return {"ok": False, "error": "filters must be a list"}
    # None means the card's columns are unknown; an empty list allows no filter.
    allowed_columns = body.get("allowed_columns")
    if allowed_columns is not None:
        if not isinstance(allowed_columns, list):
            return {"ok": False, "error": "allowed_columns must be a list"}
        allowed_column_set = {str(column) for column in allowed_columns}
        disallowed = [
            str(filter_data.get("column"))
            for filter_data in filters
            if isinstance(filter_data, dict)
            and filter_data.get("column")
            and str(filter_data.get("column")) not in allowed_column_set
        ]
        if disallowed:
            return {
                "ok": False,
                "error": (
                    "Dashboard filter column is not shared across runnable cards: "
                    + ", ".join(disallowed)
                ),
            }

    tool_input: dict[str, Any] = {
        "sql": sql,
        "title": body.get("title") or "Dashboard card",
        "plotly_spec": body.get("plotly_spec") or {},
    }
    try:
        if tool == "visualize_map":
            tool_input = normalize_map_input(tool_input)
            for layer in tool_input["plotly_spec"]["layers"]:
                if isinstance(layer, dict):
                    layer["sql"] = _apply_dashboard_filters(layer["sql"], filters)
            tool_input = normalize_map_input(tool_input)
        else:
            tool_input["sql"] = _apply_dashboard_filters(sql, filters)
    except ValueError as exc:
        return {"ok": False, "error": str(exc)}

    result = await execute_tool(
        tool,
        tool_input,
        run_sql=state.sql_runner.run_sql,
        schema_map=state.schema_map or None,
        dialect=state.sql_dialect,
        measure_rules=state.measure_rules or None,
        query_logger=state.query_logger,
        session_id=str(body.get("session_id") or ""),
        user_question="[Dashboard filter]",
    )

    return {
        "ok": not bool(result.meta.get("error")),
        "html": result.result_html,
        "type": "chart" if result.plotly_spec is not None else "table",
        "title": body.get("title") or "",
        "meta": result.meta,
        "sql": tool_input["sql"],
        "plotly_spec": result.plotly_spec,
        "error": result.meta.get("error"),
    }


def _dashboard_item_columns(item: dict[str, Any]) -> list[Any] | None:
    """Return the columns a card's last run reported, or None if unknown."""
    source_meta = item.get("source_meta")
    meta = source_meta.get("meta") if isinstance(source_meta, dict) else None
    columns = meta.get("columns") if isinstance(meta, dict) else None
    return columns if isinstance(columns, list) else None


@app.post("/api/dashboard/filter-values")
async def get_dashboard_filter_values(request: Request, state: AppState = Depends(get_state)):  # noqa: C901
    """Return distinct post-aggregation values for a dashboard filter column."""
    if state.sql_runner is None:
        return {"ok": False, "error": "SQL runner not initialized", "values": []}

    body = await request.json()
    column = str(body.get("column") or "").strip()
    if not column:
        return {"ok": False, "error": "column is required", "values": []}
    try:
        quoted_column = _quote_dashboard_filter_identifier(column)
    except ValueError as exc:
        return {"ok": False, "error": str(exc), "values": []}

    allowed_columns = body.get("allowed_columns") or []
    if allowed_columns:
        if not isinstance(allowed_columns, list):
            return {"ok": False, "error": "allowed_columns must be a list", "values": []}
        allowed_column_set = {str(item) for item in allowed_columns}
        if column not in allowed_column_set:
            return {
                "ok": False,
                "error": f"Dashboard filter column is not shared across runnable cards: {column}",
                "values": [],
            }

    items = body.get("items") or []
    if not isinstance(items, list):
        return {"ok": False, "error": "items must be a list", "values": []}
    filters = body.get("filters") or []
    if not isinstance(filters, list):
        return {"ok": False, "error": "filters must be a list", "values": []}

    try:
        limit = int(body.get("limit") or 100)
    except (TypeError, ValueError):
        limit = 100
    limit = max(1, min(limit, 100))

    values: list[Any] = []
    comparison_filters = [
        item
        for item in filters
        if isinstance(item, dict) and str(item.get("column") or "").strip() != column
    ]
    for item in items:
        if not isinstance(item, dict):
            continue
        if item.get("type") not in {"chart", "table"}:
            continue
        item_filters = comparison_filters
        known_columns = _dashboard_item_columns(item)
        if known_columns is not None:
            if column not in known_columns:
                continue
            item_filters = [
                f for f in comparison_filters if str(f.get("column")).strip() in known_columns
            ]
        for sql in item_queries(item):
            try:
                filtered_sql = _apply_dashboard_filters(sql, item_filters)
            except ValueError as exc:
                return {"ok": False, "error": str(exc), "values": []}

            distinct_sql = (
                f"SELECT DISTINCT {quoted_column} AS value\n"
                "FROM (\n"
                f"{filtered_sql}\n"
                ") AS datasight_dashboard_values\n"
                f"WHERE {quoted_column} IS NOT NULL\n"
                f"ORDER BY {quoted_column}\n"
                f"LIMIT {limit}"
            )
            try:
                df = await state.sql_runner.run_sql(distinct_sql)
            except Exception as exc:
                return {"ok": False, "error": str(exc), "values": []}
            if "value" in df.columns:
                values.extend(df["value"].tolist())
        values = _normalize_dashboard_filter_values(values, limit)
        if len(values) >= limit:
            break

    return {"ok": True, "values": values, "limit": limit}


@app.get("/api/reports")
async def list_reports(state: AppState = Depends(get_state)):
    """Return the caller's saved reports."""
    if state.reports is None:
        return {"reports": []}
    return {"reports": await asyncio.to_thread(state.reports.list_all)}


@app.post("/api/reports")
async def add_report(request: Request, state: AppState = Depends(get_state)):
    """Save a new report."""
    if state.reports is None:
        return {"ok": False, "error": "No project loaded"}
    body = await request.json()
    sql = body.get("sql", "").strip()
    tool = body.get("tool", "run_sql")
    name = body.get("name", "").strip()
    plotly_spec = body.get("plotly_spec")
    if not sql:
        return {"error": "sql is required"}
    report = await asyncio.to_thread(state.reports.add, sql, tool, name, plotly_spec)
    return {"report": report}


@app.patch("/api/reports/{report_id}")
async def update_report(  # noqa: C901
    report_id: int, request: Request, state: AppState = Depends(get_state)
):
    """Update a saved report's SQL, name, or plotly_spec."""
    if state.reports is None:
        return {"ok": False, "error": "No project loaded"}
    body = await request.json()
    fields: dict[str, Any] = {}
    if "sql" in body:
        sql = body["sql"].strip()
        if not sql:
            return {"ok": False, "error": "sql cannot be empty"}
        fields["sql"] = sql
    if "name" in body:
        fields["name"] = body["name"].strip()
    if "plotly_spec" in body:
        fields["plotly_spec"] = body["plotly_spec"]
    if not fields:
        return {"ok": False, "error": "No fields to update"}
    report = await asyncio.to_thread(state.reports.get, report_id)
    if report and report["tool"] == "visualize_map":
        # A map runs its layers' SQL; the report's own SQL is only a display copy.
        if "plotly_spec" in fields:
            spec = fields["plotly_spec"]
            fields["sql"] = normalize_map_input({"plotly_spec": spec})["sql"]
            if not fields["sql"]:
                return {"ok": False, "error": "A map needs at least one layer with SQL"}
        elif "sql" in fields:
            return {"ok": False, "error": "Edit a map's SQL in its layers"}
    updated = await asyncio.to_thread(state.reports.update, report_id, fields)
    if updated is None:
        return {"ok": False, "error": "Report not found"}
    return {"ok": True, "report": updated}


@app.delete("/api/reports/{report_id}")
async def remove_report(report_id: int, state: AppState = Depends(get_state)):
    """Remove a saved report."""
    if state.reports is None:
        return {"ok": True}
    await asyncio.to_thread(state.reports.delete, report_id)
    return {"ok": True}


@app.delete("/api/reports")
async def clear_reports(state: AppState = Depends(get_state)):
    """Remove all saved reports."""
    if state.reports is None:
        return {"ok": True}
    await asyncio.to_thread(state.reports.clear)
    return {"ok": True}


@app.post("/api/reports/{report_id}/run")
async def run_report(report_id: int, state: AppState = Depends(get_state)):
    """Re-execute one of the caller's saved reports against fresh data."""
    if state.reports is None:
        return {"ok": False, "error": "No project loaded"}
    report = await asyncio.to_thread(state.reports.get, report_id)
    if report is None:
        return {"ok": False, "error": "Report not found"}
    if state.sql_runner is None:
        return {"ok": False, "error": "SQL runner not initialized"}

    result = await execute_tool(
        report["tool"],
        {
            "sql": report["sql"],
            "title": report.get("name", "Report"),
            **({"plotly_spec": report["plotly_spec"]} if "plotly_spec" in report else {}),
        },
        run_sql=state.sql_runner.run_sql,
        schema_map=state.schema_map or None,
        dialect=state.sql_dialect,
        measure_rules=state.measure_rules or None,
        query_logger=state.query_logger,
        session_id="",
        user_question=f"[Report] {report.get('name', '')}",
    )

    return {
        "ok": True,
        "html": result.result_html or "",
        "type": "chart" if result.plotly_spec is not None else "table",
        "title": report.get("name", ""),
        "meta": result.meta,
        # The saved spec holds column names; only the resolved one can be drawn.
        "plotly_spec": result.plotly_spec or report.get("plotly_spec"),
    }


@app.get("/api/settings")
async def get_settings(state: AppState = Depends(get_state)):
    """Return current feature toggles."""
    return {
        "confirm_sql": state.confirm_sql,
        "explain_sql": state.explain_sql,
        "clarify_sql": state.clarify_sql,
        "show_cost": state.show_cost,
        "show_provenance": state.show_provenance,
        "street_basemap": state.street_basemap,
    }


@app.post("/api/settings")
async def update_settings(request: Request, state: AppState = Depends(get_state)):
    """Update feature toggles."""
    body = await request.json()
    async with state.state_lock:
        need_rebuild = False
        if "confirm_sql" in body:
            state.confirm_sql = bool(body["confirm_sql"])
        if "explain_sql" in body:
            old = state.explain_sql
            state.explain_sql = bool(body["explain_sql"])
            if old != state.explain_sql:
                need_rebuild = True
        if "clarify_sql" in body:
            old = state.clarify_sql
            state.clarify_sql = bool(body["clarify_sql"])
            if old != state.clarify_sql:
                need_rebuild = True
        if "show_cost" in body:
            state.show_cost = bool(body["show_cost"])
        if "show_provenance" in body:
            state.show_provenance = bool(body["show_provenance"])
        if "street_basemap" in body:
            state.street_basemap = bool(body["street_basemap"])
        if need_rebuild:
            state.rebuild_system_prompt(clear_insights=False)
    logger.info(
        f"Settings updated: confirm_sql={state.confirm_sql}, "
        f"explain_sql={state.explain_sql}, clarify_sql={state.clarify_sql}, "
        f"show_cost={state.show_cost}, show_provenance={state.show_provenance}, "
        f"street_basemap={state.street_basemap}"
    )
    return {
        "confirm_sql": state.confirm_sql,
        "explain_sql": state.explain_sql,
        "clarify_sql": state.clarify_sql,
        "show_cost": state.show_cost,
        "show_provenance": state.show_provenance,
        "street_basemap": state.street_basemap,
    }


def _has_llm_api_key() -> bool:
    """Check if a real API key is configured for the current provider."""
    provider = os.environ.get("LLM_PROVIDER", "anthropic")
    if provider == "ollama":
        return True
    if provider == "anthropic":
        return bool(os.environ.get("ANTHROPIC_API_KEY", "").strip())
    if provider == "openai":
        return bool(os.environ.get("OPENAI_API_KEY", "").strip())
    return False


@app.get("/api/settings/llm")
async def get_llm_settings(state: AppState = Depends(get_state)):
    """Return current LLM configuration (never exposes actual API key)."""
    if is_hosted():
        # The operator configures the LLM; report only what the UI needs.
        # Before a project loads, the user's state has no client: show the operator's.
        llm_state = state if state.llm_client is not None else _state
        connected = llm_state.llm_client is not None
        return {
            "provider": llm_state.llm_provider,
            "model": llm_state.model or "",
            "base_url": "",
            "has_api_key": connected,
            "connected": connected,
            "env_keys": {},
            "env_models": {},
            "second_opinion": _second_opinion_info(llm_state),
        }
    provider = os.environ.get("LLM_PROVIDER", "anthropic")

    has_key = _has_llm_api_key()
    connected = state.llm_client is not None and has_key

    return {
        "provider": provider,
        "model": state.model or "",
        "base_url": os.environ.get(
            {
                "ollama": "OLLAMA_BASE_URL",
                "openai": "OPENAI_BASE_URL",
            }.get(provider, "ANTHROPIC_BASE_URL"),
            "",
        )
        or "",
        "has_api_key": has_key,
        "connected": connected,
        # Per-provider env availability so UI can show "Set from environment"
        "env_keys": {
            "anthropic": bool(os.environ.get("ANTHROPIC_API_KEY", "").strip()),
            "ollama": True,
            "openai": bool(os.environ.get("OPENAI_API_KEY", "").strip()),
        },
        "env_models": {
            "anthropic": os.environ.get("ANTHROPIC_MODEL", ""),
            "ollama": os.environ.get("OLLAMA_MODEL", ""),
            "openai": os.environ.get("OPENAI_MODEL", ""),
        },
        "second_opinion": _second_opinion_info(state),
    }


def _second_opinion_info(state: AppState) -> dict[str, Any]:
    """The second-opinion model as the settings UI shows it."""
    return {
        "enabled": state.second_opinion_client is not None,
        "provider": state.second_opinion_provider,
        "model": state.second_opinion_model,
    }


@app.get("/api/project-health")
async def get_project_health(state: AppState = Depends(get_state)):
    """Return lightweight project health diagnostics for the UI."""
    health, cached = await _get_cached_insight(
        state,
        "project-health",
        lambda: _build_project_health(state),
    )
    return {**health, "cached": cached}


@app.post("/api/settings/llm")
async def update_llm_settings(request: Request, state: AppState = Depends(get_state)):  # noqa: C901
    """Update LLM configuration and reinitialize the client.

    Request body:
        provider: "anthropic" | "ollama" | "openai"
        api_key: API key (optional for ollama)
        model: model name
        base_url: custom base URL (optional)
    """
    body = await request.json()
    provider = body.get("provider", "anthropic")
    api_key = body.get("api_key", "")
    model = body.get("model", "")
    base_url = body.get("base_url", "")
    if not isinstance(provider, str) or provider not in SUPPORTED_PROVIDERS:
        valid = ", ".join(sorted(SUPPORTED_PROVIDERS))
        raise HTTPException(
            status_code=400, detail=f"Unknown LLM provider {provider!r}. Choose one of: {valid}."
        )

    async with state.state_lock:
        # Set environment variables for the chosen provider
        os.environ["LLM_PROVIDER"] = provider
        _set_provider_env(provider, api_key=api_key, base_url=base_url)
        if model:
            os.environ[f"{provider.upper()}_MODEL"] = model

        # Reinitialize LLM client
        init_llm_client(state)
        state.clear_insight_cache()

        # Rebuild system prompt if schema is loaded
        if state.schema_text:
            state.rebuild_system_prompt()

        connected = state.llm_client is not None

    # Validate the connection with a lightweight test request
    error_msg = ""
    if connected and state.llm_client is not None:
        error_msg = await _ping_llm(state.llm_client, state.model)
        if error_msg:
            logger.warning(f"LLM validation failed for provider={provider}: {error_msg}")
            connected = False
        else:
            logger.info(f"LLM configured: provider={provider}, model={state.model}")
    else:
        logger.warning(f"LLM configuration failed for provider={provider}")

    return {
        "connected": connected,
        "provider": provider,
        "model": state.model or "",
        "has_api_key": _has_llm_api_key(),
        "base_url": "",
        "error": error_msg if not connected else "",
        "second_opinion": _second_opinion_info(state),
        "env_keys": {
            "anthropic": bool(os.environ.get("ANTHROPIC_API_KEY", "").strip()),
            "ollama": True,
            "openai": bool(os.environ.get("OPENAI_API_KEY", "").strip()),
        },
        "env_models": {
            "anthropic": os.environ.get("ANTHROPIC_MODEL", ""),
            "ollama": os.environ.get("OLLAMA_MODEL", ""),
            "openai": os.environ.get("OPENAI_MODEL", ""),
        },
    }


def _set_provider_env(provider: str, *, api_key: str = "", base_url: str = "") -> None:
    """Store a provider's API key and base URL in the environment (local mode only)."""
    if api_key and provider in ("anthropic", "openai"):
        os.environ[f"{provider.upper()}_API_KEY"] = api_key
    if base_url:
        os.environ[f"{provider.upper()}_BASE_URL"] = base_url


async def _ping_llm(client: LLMClient, model: str) -> str:
    """Send a tiny request; return the error message, or "" if it worked."""
    try:
        await client.create_message(
            model=model,
            # The Responses API's minimum. Thinking models may stop at the
            # limit without answering, which still proves the connection.
            max_tokens=16,
            system="Reply with OK.",
            messages=[{"role": "user", "content": "ping"}],
            tools=[],
        )
    except Exception as e:
        return str(e)
    return ""


@app.post("/api/settings/second-opinion-llm")
async def update_second_opinion_settings(request: Request, state: AppState = Depends(get_state)):
    """Configure or turn off the second-opinion model.

    Request body:
        enabled: false turns the second-opinion model off.
        provider: "anthropic" | "ollama" | "openai"
        model: model name (default: the provider's configured model)
        api_key, base_url: optional; shared with the primary model's provider settings
    """
    body = await request.json()
    if body.get("enabled") is False:
        async with state.state_lock:
            os.environ.pop("SECOND_OPINION_LLM_PROVIDER", None)
            os.environ.pop("SECOND_OPINION_MODEL", None)
            init_second_opinion_client(state)
        return {**_second_opinion_info(state), "connected": False, "error": ""}

    provider = body.get("provider", "anthropic")
    if not isinstance(provider, str) or provider not in SUPPORTED_PROVIDERS:
        valid = ", ".join(sorted(SUPPORTED_PROVIDERS))
        raise HTTPException(
            status_code=400, detail=f"Unknown LLM provider {provider!r}. Choose one of: {valid}."
        )
    model = str(body.get("model") or "").strip()
    async with state.state_lock:
        os.environ["SECOND_OPINION_LLM_PROVIDER"] = provider
        if model:
            os.environ["SECOND_OPINION_MODEL"] = model
        else:
            os.environ.pop("SECOND_OPINION_MODEL", None)
        _set_provider_env(
            provider, api_key=body.get("api_key") or "", base_url=body.get("base_url") or ""
        )
        try:
            init_second_opinion_client(state)
        except ConfigurationError as e:
            raise HTTPException(status_code=400, detail=str(e)) from e

    error_msg = "Failed to create the client. Check the API key and settings."
    if state.second_opinion_client is not None:
        error_msg = await _ping_llm(state.second_opinion_client, state.second_opinion_model)
    if error_msg:
        logger.warning(
            f"Second-opinion LLM validation failed for provider={provider}: {error_msg}"
        )
    else:
        logger.info(
            f"Second-opinion LLM configured: provider={provider}, model={state.second_opinion_model}"
        )
    return {**_second_opinion_info(state), "connected": not error_msg, "error": error_msg}


@app.post("/api/sql-confirm/{request_id}")
async def sql_confirm(request_id: str, request: Request, state: AppState = Depends(get_state)):
    """Approve, edit, or reject a pending SQL confirmation."""
    body = await request.json()
    action = body.get("action", "reject")
    edited_sql = body.get("sql")

    pending = state.pending_confirms.get(request_id)
    if not pending or pending["owner"] != request_user():
        return {"error": "No pending confirmation with that ID"}

    pending["action"] = action
    if action == "edit" and edited_sql:
        pending["sql"] = edited_sql
    pending["event"].set()
    return {"ok": True}


@app.delete("/api/conversations")
async def clear_conversations(state: AppState = Depends(get_state)):
    """Remove all conversations."""
    if state.conversations is None:
        return {"ok": True}
    await asyncio.to_thread(state.conversations.clear_all)
    return {"ok": True}


@app.get("/api/conversations")
async def list_conversations(state: AppState = Depends(get_state)):
    """Return the caller's conversations, newest first."""
    if state.conversations is None:
        return {"conversations": []}
    conversations = await asyncio.to_thread(state.conversations.list_all)
    return {"conversations": list(reversed(conversations))}


@app.get("/api/conversations/{session_id}")
async def get_conversation(session_id: str, state: AppState = Depends(get_state)):
    """Return the event log for one of the caller's conversations (for replay)."""
    validate_session_id(session_id)
    if state.conversations is None:
        return SafeJSONResponse(
            {"events": [], "title": "Untitled", "dashboard": _empty_dashboard()}
        )
    # Raises NotOwnerError (404) for another user's conversation.
    data = await asyncio.to_thread(state.conversations.get, session_id)
    dashboard = data.get("dashboard")
    if not isinstance(dashboard, dict):
        dashboard = _empty_dashboard()
    return SafeJSONResponse(
        {
            "events": data["events"],
            "title": data.get("title", "Untitled"),
            "dashboard": dashboard,
        }
    )


@app.get("/api/conversations/{session_id}/events/{event_index}/plotly-spec")
async def get_conversation_plotly_spec(
    session_id: str,
    event_index: int,
    state: AppState = Depends(get_state),
):
    """Return the Plotly spec for a persisted chart event."""
    validate_session_id(session_id)
    if state.conversations is None:
        return SafeJSONResponse({"plotly_spec": None})
    data = await asyncio.to_thread(state.conversations.get, session_id)
    events = data.get("events", [])
    if event_index < 0 or event_index >= len(events):
        return SafeJSONResponse({"plotly_spec": None})
    event = events[event_index]
    if event.get("event") != EventType.TOOL_RESULT:
        return SafeJSONResponse({"plotly_spec": None})
    event_data = event.get("data") or {}
    return SafeJSONResponse(
        {
            "plotly_spec": event_data.get("plotly_spec") or event_data.get("plotlySpec"),
        }
    )


@app.post("/api/chat")
async def chat(request: Request, state: AppState = Depends(get_state)):
    """Handle chat messages with SSE streaming."""
    body = await request.json()
    message = body.get("message", "").strip()
    session_id = body.get("session_id", "default")
    second_opinion = body.get("second_opinion") is True
    truncate_raw = body.get("truncate_before_turn")
    truncate_before_turn: int | None = None
    if truncate_raw is not None:
        if not isinstance(truncate_raw, int) or isinstance(truncate_raw, bool) or truncate_raw < 0:
            return StreamingResponse(
                iter(
                    [
                        f'event: {EventType.ERROR}\ndata: {{"error":"Invalid truncate_before_turn"}}\n\n'
                    ]
                ),
                media_type="text/event-stream",
            )
        truncate_before_turn = truncate_raw

    try:
        validate_session_id(session_id)
    except InvalidSessionIdError:
        return StreamingResponse(
            iter([f'event: {EventType.ERROR}\ndata: {{"error":"Invalid session ID"}}\n\n']),
            media_type="text/event-stream",
        )

    if not message:
        return StreamingResponse(
            iter(["event: done\ndata: {}\n\n"]),
            media_type="text/event-stream",
        )

    owner = (
        await asyncio.to_thread(state.conversations.owner_of, session_id)
        if state.conversations
        else None
    )
    if owner not in (None, state.user):
        error = json.dumps({"error": "Conversation not found"})
        return StreamingResponse(
            iter([f"event: {EventType.ERROR}\ndata: {error}\n\n", "event: done\ndata: {}\n\n"]),
            media_type="text/event-stream",
        )

    # Conversation ids are unique per project; ephemeral sessions are per user.
    session_lock = _session_lock(state, session_id)

    async def locked_generator() -> AsyncGenerator[str, None]:
        async with session_lock:
            try:
                async for event in generate_chat_response(
                    message,
                    session_id,
                    state,
                    request=request,
                    truncate_before_turn=truncate_before_turn,
                    second_opinion=second_opinion,
                ):
                    yield event
            except Exception as exc:
                logger.exception("Chat stream failed")
                yield f"event: {EventType.ERROR}\ndata: {json.dumps({'error': str(exc)})}\n\n"
                yield "event: done\ndata: {}\n\n"

    return _throttled_stream(state, locked_generator)


def _session_lock(state: AppState, session_id: str) -> asyncio.Lock:
    # Conversation ids are unique per project; ephemeral sessions are per user.
    lock_key = (
        ("project", state.project_dir, session_id)
        if state.conversations
        else ("user", state.user, session_id)
    )
    return _session_locks.setdefault(lock_key, asyncio.Lock())


DIFFERENCES_PROMPT = """\
Two models answered the same question about a database, each with its own \
SQL query. Explain why their results differ.

List only differences that change the numbers: which rows each query \
includes (filters, codes or categories in one list but not the other, time \
range, joins that drop or duplicate rows), how it aggregates, and units. Be \
specific: name the codes, tables and values involved, and say roughly how \
much each difference moves the result when you can tell. Put the biggest \
difference first. Do not mention differences that leave the numbers \
unchanged, such as query structure, column names, extra columns or row \
order. Do not say which answer is right.

If the results differ only in presentation, say so in one sentence. \
Otherwise answer with at most 5 short Markdown bullets."""


def _result_sample(df: pd.DataFrame) -> str:
    return f"{len(df)} rows x {df.shape[1]} columns:\n{csv_preview(df, limit=4000)}"


async def _describe_differences(state: AppState, session_id: str, turn_id: str) -> str:
    """Have the second-opinion model describe how a second opinion differs."""
    if state.conversations is None:
        msg = "Comparing answers needs a saved conversation."
        raise ConfigurationError(msg)
    client = state.second_opinion_client
    if client is None or state.sql_runner is None:
        msg = "No second-opinion model configured. Open Settings to choose one."
        raise ConfigurationError(msg)
    conv = await asyncio.to_thread(state.conversations.get, session_id)
    evt = next(
        (
            e
            for e in conv["events"]
            if e.get("event") == EventType.SECOND_OPINION
            and (e.get("data") or {}).get("turn_id") == turn_id
        ),
        None,
    )
    if evt is None:
        msg = "That second opinion has no query results to compare."
        raise ConfigurationError(msg)
    data = evt["data"]
    if data.get("differences"):
        return data["differences"]
    question = next(
        e["data"]["text"]
        for e in conv["events"]
        if e.get("event") == EventType.USER_MESSAGE and e["data"].get("turn_id") == turn_id
    )
    first, second = await _rerun_answers(state, data["first_sql"], data["second_sql"])
    prompt = (
        f"Question: {question}\n\n"
        f"First answer's SQL:\n{data['first_sql'].strip()}\n\n"
        f"First answer's result: {_result_sample(first)}\n"
        f"Second answer's SQL:\n{data['second_sql'].strip()}\n\n"
        f"Second answer's result: {_result_sample(second)}"
    )
    model, provider = state.second_opinion_model, state.second_opinion_provider
    response = await client.create_message(
        model=model,
        system=DIFFERENCES_PROMPT,
        messages=[{"role": "user", "content": prompt}],
        tools=[],
        # Room for thinking: current models may think by default.
        max_tokens=4096,
    )
    usage = response.usage
    tokens: dict[str, Any] = {
        "cache_creation_input_tokens": usage.cache_creation_input_tokens,
        "cache_read_input_tokens": usage.cache_read_input_tokens,
        "provider": provider,
    }
    log_query_cost(model, 1, usage.input_tokens, usage.output_tokens, **tokens)
    if state.query_logger:
        cost = build_cost_data(model, 1, usage.input_tokens, usage.output_tokens, **tokens)
        await asyncio.to_thread(
            state.query_logger.log_cost,
            session_id=session_id,
            user_question=question,
            api_calls=1,
            input_tokens=usage.input_tokens,
            output_tokens=usage.output_tokens,
            cache_creation_input_tokens=usage.cache_creation_input_tokens,
            cache_read_input_tokens=usage.cache_read_input_tokens,
            estimated_cost=cost.get("estimated_cost"),
            turn_id=turn_id,
        )
    text = "".join(b.text for b in response.content if isinstance(b, TextBlock)).strip()
    data["differences"] = text
    await state.save_session(session_id)
    return text


@app.post("/api/second-opinion/differences")
async def second_opinion_differences(request: Request, state: AppState = Depends(get_state)):
    """Describe how a second opinion differs from the first answer, as one SSE event.

    Request body: session_id, turn_id (the second opinion's turn).
    """
    body = await request.json()
    session_id = body.get("session_id", "default")
    turn_id = str(body.get("turn_id") or "")
    try:
        validate_session_id(session_id)
    except InvalidSessionIdError:
        raise HTTPException(status_code=400, detail="Invalid session ID") from None
    owner = (
        await asyncio.to_thread(state.conversations.owner_of, session_id)
        if state.conversations
        else None
    )
    if owner not in (None, state.user):
        raise HTTPException(status_code=404, detail="Conversation not found")

    async def events() -> AsyncGenerator[str, None]:
        async with _session_lock(state, session_id):
            try:
                text = await _describe_differences(state, session_id, turn_id)
            except Exception as exc:
                logger.exception("Describing second-opinion differences failed")
                yield f"event: {EventType.ERROR}\ndata: {json.dumps({'error': str(exc)})}\n\n"
                return
            yield f"event: differences\ndata: {json.dumps({'text': text})}\n\n"

    return _throttled_stream(state, events)


_turn_limiter = TurnLimiter()


def _throttled_stream(
    state: AppState, events: Callable[[], AsyncGenerator[str, None]]
) -> StreamingResponse | JSONResponse:
    """Stream an LLM turn; in hosted mode, refuse it (429) or queue it behind others."""
    if not is_hosted():
        return StreamingResponse(events(), media_type="text/event-stream")
    # The budget spans every catalog project's query log.
    try:
        reservation = _turn_limiter.admit(state.user, [user_db_path(p) for p in project_catalog()])
    except TurnRefused as refusal:
        return JSONResponse({"error": str(refusal)}, status_code=429)

    async def limited() -> AsyncGenerator[str, None]:
        reservation.started = True  # from now on, only release() ends it
        try:
            async with _turn_limiter.turn() as (position, slot):
                if position:
                    yield f"event: queued\ndata: {json.dumps({'position': position})}\n\n"
                await slot
                async with aclosing(events()) as stream:
                    async for event in stream:
                        yield event
        finally:
            _turn_limiter.release(reservation)

    return StreamingResponse(limited(), media_type="text/event-stream")


@app.post("/api/clear")
async def clear_session(request: Request, state: AppState = Depends(get_state)):
    """Clear a chat session."""
    body = await request.json()
    session_id = body.get("session_id", "default")
    if state.conversations is None:
        return {"ok": True}
    await asyncio.to_thread(state.conversations.delete, session_id)
    return {"ok": True}


@app.post("/api/export/{session_id}")
async def export_session(session_id: str, request: Request, state: AppState = Depends(get_state)):
    """Export a conversation as HTML (plain or interactive), Python, or a bundle zip."""
    from datasight.export import (
        export_session_bundle,
        export_session_html,
        export_session_interactive,
        export_session_python,
        normalize_bundle_includes,
    )

    try:
        validate_session_id(session_id)
    except InvalidSessionIdError:
        return PlainTextResponse(content="Invalid session ID", status_code=400)

    body = await request.json()
    exclude = body.get("exclude_indices", [])
    exclude_set = set(exclude) if exclude else None
    fmt = (body.get("format") or "html").lower()
    include = body.get("include")

    if state.conversations is None:
        if fmt == "html":
            return HTMLResponse(content="<p>No conversation data available.</p>", status_code=200)
        return PlainTextResponse(content="No conversation data available.", status_code=404)

    data = await asyncio.to_thread(state.conversations.get, session_id)
    events = data.get("events", [])
    title = data.get("title", "datasight session")

    if fmt == "py":
        db_path, db_mode = _resolve_export_db_target(state)
        script = export_session_python(
            events,
            title=title,
            db_path=db_path,
            db_mode=db_mode,
            exclude_indices=exclude_set,
        )
        return PlainTextResponse(
            content=script,
            media_type="text/x-python",
            headers={
                "Content-Disposition": 'attachment; filename="datasight-session.py"',
            },
        )

    if fmt == "bundle":
        db_path, db_mode = _resolve_export_db_target(state)
        try:
            include_values = normalize_bundle_includes(include)
            bundle = export_session_bundle(
                events,
                title=title,
                session_id=session_id,
                db_path=db_path,
                db_mode=db_mode,
                exclude_indices=exclude_set,
                include=include_values,
                street_basemap=state.street_basemap,
            )
        except ValueError as exc:
            return PlainTextResponse(content=str(exc), status_code=400)
        return StreamingResponse(
            iter([bundle]),
            media_type="application/zip",
            headers={
                "Content-Disposition": 'attachment; filename="datasight-bundle.zip"',
            },
        )

    if fmt == "interactive":
        try:
            # Keeps the project, and its database connection, until the export ends.
            async with state.state_lock:
                if state.sql_runner is None or state.conversations is None:
                    return PlainTextResponse(content="SQL runner not initialized", status_code=400)
                # The project may have changed while waiting for the lock.
                data = await asyncio.to_thread(state.conversations.get, session_id)
                async with uncached_read_only(state.sql_runner) as runner:
                    html = await export_session_interactive(
                        list(data.get("events", [])),
                        runner.run_sql,
                        title=data.get("title", "datasight session"),
                        exclude_indices=exclude_set,
                        schema_map=state.schema_map or None,
                        dialect=state.sql_dialect,
                        measure_rules=state.measure_rules or None,
                        street_basemap=state.street_basemap,
                    )
        except (FileNotFoundError, DatasightConnectionError) as exc:
            return PlainTextResponse(content=str(exc), status_code=500)
    else:
        html = export_session_html(
            events,
            title=title,
            exclude_indices=exclude_set,
            street_basemap=state.street_basemap,
        )
    return HTMLResponse(
        content=html,
        headers={
            "Content-Disposition": 'attachment; filename="datasight-export.html"',
        },
    )


def _resolve_export_db_target(state: AppState) -> tuple[str, str]:
    """Resolve (db_path, db_mode) for embedding into an exported Python script.

    Returns absolute paths for file-backed databases. For non-file backends or
    when no project is loaded, returns ("", db_mode) so the script renders a
    TODO scaffold instead of a hardcoded connection.
    """
    from datasight.cli import resolve_db_path

    # The loaded project's settings: the CLI's resolve_settings writes .env into os.environ.
    settings = state.settings
    if not state.project_dir or settings is None:
        return "", state.sql_dialect or "duckdb"
    db_mode = settings.database.mode or "duckdb"
    db_path = resolve_db_path(settings, state.project_dir)
    return db_path, db_mode


@app.post("/api/dashboard/export")
async def export_dashboard(request: Request, state: AppState = Depends(get_state)):
    """Export dashboard as self-contained HTML."""
    from datasight.export import export_dashboard_html

    body = await request.json()
    items = body.get("items", [])
    title = body.get("title", "")
    columns = body.get("columns", 2)
    filters = body.get("filters", [])

    html = export_dashboard_html(
        items,
        title=title,
        columns=columns,
        filters=filters,
        street_basemap=state.street_basemap,
    )
    return HTMLResponse(
        content=html,
        headers={
            "Content-Disposition": 'attachment; filename="datasight-dashboard.html"',
        },
    )
