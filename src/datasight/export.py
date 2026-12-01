"""
Export a datasight conversation session as a self-contained HTML page.

Renders user messages, assistant responses, SQL results (tables), and
Plotly charts into a single shareable HTML file.
"""

from __future__ import annotations

import asyncio
import base64
import csv
from datetime import datetime, timezone
from html import unescape
from html.parser import HTMLParser
from io import BytesIO, StringIO
import json
import re
import zipfile
from typing import Any

import pandas as pd

from datasight import __version__
from datasight.agent import (
    df_to_html_table,
    execute_sql_with_validation,
    resolve_map_layer,
    resolve_plotly_spec,
    stable_category_colors,
)
from datasight.chart import (
    DECK_CDN,
    MAPLIBRE_CDN,
    MAPLIBRE_CSS,
    build_chart_html,
    is_deck_spec,
    item_queries,
)
from datasight.events import EventType
from datasight.runner import RunSql
from datasight.sql_validation import MeasureAggregationRule, is_read_only_query
from datasight.templating import (
    escape_html_attr,
    inline_frontend_script,
    json_for_script,
    render_template,
)

PLOTLY_CDN = "https://cdn.plot.ly/plotly-2.35.2.min.js"
MARKED_CDN = "https://cdn.jsdelivr.net/npm/marked/marked.min.js"
HLJS_CDN = "https://cdnjs.cloudflare.com/ajax/libs/highlight.js/11.9.0/highlight.min.js"
HLJS_SQL_CDN = "https://cdnjs.cloudflare.com/ajax/libs/highlight.js/11.9.0/languages/sql.min.js"
HLJS_CSS = "https://cdnjs.cloudflare.com/ajax/libs/highlight.js/11.9.0/styles/github.min.css"
DOMPURIFY_CDN = "https://cdn.jsdelivr.net/npm/dompurify@3/dist/purify.min.js"
DUCKDB_WASM_CDN = "https://cdn.jsdelivr.net/npm/@duckdb/duckdb-wasm@1.32.0/+esm"
DEFAULT_MAX_ROWS_PER_RESULT = 1_000_000
DEFAULT_MAX_EMBED_MB = 50
BUNDLE_MANIFEST_VERSION = 1
BUNDLE_INCLUDE_CHOICES = ("html", "sql", "python", "csv", "charts", "metadata")


def _format_provenance_tools(tools: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Format provenance tool entries for Mustache rendering."""
    formatted: list[dict[str, Any]] = []
    for tool in tools:
        validation = tool.get("validation") or {}
        execution = tool.get("execution") or {}
        columns = execution.get("columns") or []
        formatted.append(
            {
                "tool": tool.get("tool") or "tool",
                "sql": tool.get("formatted_sql") or tool.get("sql") or "",
                "validation_status": validation.get("status") or "not_run",
                "validation_errors": validation.get("errors") or [],
                "execution_status": execution.get("status") or "unknown",
                "execution_time_ms": execution.get("execution_time_ms"),
                "row_count": execution.get("row_count"),
                "column_count": execution.get("column_count"),
                "columns": ", ".join(str(column) for column in columns),
                "error": execution.get("error") or "",
            }
        )
    return formatted


def _format_provenance(data: dict[str, Any]) -> dict[str, Any]:
    """Format a provenance event for the export_provenance template."""
    llm = data.get("llm") or {}
    return {
        "model": data.get("model", ""),
        "dialect": data.get("dialect", ""),
        "project_dir": data.get("project_dir", ""),
        "api_calls": llm.get("api_calls"),
        "input_tokens": llm.get("input_tokens"),
        "output_tokens": llm.get("output_tokens"),
        "estimated_cost": llm.get("estimated_cost"),
        "warnings": data.get("warnings") or [],
        "tools": _format_provenance_tools(data.get("tools") or []),
    }


def _group_events_into_blocks(  # noqa: C901
    events: list[dict[str, Any]],
    exclude_indices: set[int],
    *,
    street_basemap: bool = False,
) -> list[dict[str, Any]]:
    """Group events into message blocks for rendering.

    Returns a list of block dicts with type flags for Mustache conditionals.
    Note: We pass raw text to the template and let Mustache handle escaping
    via {{}} syntax. For pre-escaped content (like HTML tables), we use
    {{{...}}} in the template.

    Exclusion is turn-based: excluding a user message index excludes the
    entire turn (user message, tools, and assistant reply). This matches
    the frontend's semantic grouping.
    """
    blocks: list[dict[str, Any]] = []
    current_user_idx: int | None = None  # Index of current turn's user message
    user_count = 0  # Counter for user messages (used as turn index)
    pending_events: list[dict[str, Any]] = []

    def flush_pending():
        nonlocal pending_events
        if pending_events:
            for evt in pending_events:
                blocks.append(evt)
            pending_events = []

    def is_turn_excluded() -> bool:
        """Check if the current turn should be excluded."""
        return current_user_idx is not None and current_user_idx in exclude_indices

    for evt in events:
        etype = evt.get("event")
        data = evt.get("data", {})

        match etype:
            case EventType.USER_MESSAGE:
                flush_pending()
                current_user_idx = user_count
                if not is_turn_excluded():
                    # Let Mustache handle escaping via {{text}}
                    blocks.append(
                        {
                            "is_user": True,
                            "text": data.get("text", ""),
                        }
                    )
                user_count += 1

            case EventType.ASSISTANT_MESSAGE:
                # Assistant is part of the current turn
                if not is_turn_excluded():
                    # Escape for HTML attribute (data-md="...")
                    pending_events.append(
                        {
                            "is_assistant": True,
                            "text": escape_html_attr(data.get("text", "")),
                        }
                    )
                flush_pending()

            case EventType.TOOL_START:
                sql = data.get("input", {}).get("sql", "")
                # Tools are part of the current turn
                if sql and not is_turn_excluded():
                    # Let Mustache handle escaping via {{sql}}
                    pending_events.append(
                        {
                            "is_sql": True,
                            "sql": sql,
                        }
                    )

            case EventType.TOOL_RESULT:
                html = data.get("html", "")
                rtype = data.get("type", "table")
                # Tools are part of the current turn
                if not is_turn_excluded():
                    if rtype == "chart":
                        spec = data.get("plotly_spec") or data.get("plotlySpec")
                        chart_html = html
                        if isinstance(spec, dict):
                            chart_html = build_chart_html(
                                spec,
                                str(data.get("title") or "Chart"),
                                street_basemap=street_basemap,
                            )
                        if chart_html:
                            pending_events.append(
                                {
                                    "is_chart": True,
                                    "html": escape_html_attr(chart_html),
                                }
                            )
                    else:
                        if html:
                            pending_events.append(
                                {
                                    "is_table": True,
                                    "html": html,  # Already escaped in df_to_html_table
                                }
                            )

            case EventType.PROVENANCE:
                if not is_turn_excluded():
                    pending_events.append({"is_provenance": True, **_format_provenance(data)})

    flush_pending()
    return blocks


def export_session_html(
    events: list[dict[str, Any]],
    title: str = "datasight session",
    exclude_indices: set[int] | None = None,
    *,
    street_basemap: bool = False,
) -> str:
    """Render conversation events as a self-contained HTML page.

    Parameters
    ----------
    events:
        List of event dicts from a conversation (same format as stored
        in ``.datasight/conversations/<id>.json``).
    title:
        Page title.
    exclude_indices:
        Optional set of turn indices (0-based, where each turn is a
        user question plus its tools and assistant response) to exclude
        from the export.

    Returns
    -------
    A complete HTML string.
    """
    if exclude_indices is None:
        exclude_indices = set()

    blocks = _group_events_into_blocks(events, exclude_indices, street_basemap=street_basemap)

    return render_template(
        "export_session",
        {
            "title": title,  # Let Mustache escape via {{title}}
            "hljs_css": HLJS_CSS,
            "hljs_cdn": HLJS_CDN,
            "hljs_sql_cdn": HLJS_SQL_CDN,
            "marked_cdn": MARKED_CDN,
            "dompurify_cdn": DOMPURIFY_CDN,
            "blocks": blocks,
        },
    )


def _shorten_for_header(text: str, max_len: int = 80) -> str:
    """Collapse whitespace and clip to one short line for a section header."""
    collapsed = " ".join((text or "").split())
    if len(collapsed) <= max_len:
        return collapsed
    return collapsed[: max_len - 1] + "…"


def _wrap_as_comments(text: str, prefix: str = "# ") -> list[str]:
    """Wrap multi-line text as Python comment lines (no line wrapping)."""
    if not text:
        return []
    return [f"{prefix}{line}" if line else "#" for line in text.splitlines()]


def normalize_bundle_includes(include: list[str] | set[str] | None) -> list[str]:
    """Normalize requested bundle artifact names."""
    if include is None:
        return list(BUNDLE_INCLUDE_CHOICES)

    normalized: list[str] = []
    aliases = {
        "chart": "charts",
        "chart_json": "charts",
        "chart-json": "charts",
        "plotly": "charts",
        "plotly_spec": "charts",
        "plotly-spec": "charts",
    }
    for item in include:
        key = aliases.get(str(item).strip().lower(), str(item).strip().lower())
        if key not in BUNDLE_INCLUDE_CHOICES:
            valid = ", ".join(BUNDLE_INCLUDE_CHOICES)
            msg = f"Unknown bundle artifact {item!r}. Valid choices: {valid}."
            raise ValueError(msg)
        if key not in normalized:
            normalized.append(key)
    return normalized


def _group_events_into_turns(  # noqa: C901
    events: list[dict[str, Any]],
    exclude_indices: set[int],
) -> list[dict[str, Any]]:
    """Group an evt_log into turns keyed by user message ordinal.

    Each returned turn is::

        {
            "index": int,  # 0-based turn index
            "question": str,
            "intro_texts": list[str],  # assistant text blocks before tools
            "final_texts": list[str],  # assistant text blocks after tools
            "tool_calls": list[ToolCall],  # SQL / chart calls in order
            "provenance": dict | None,
        }

    The agent can emit multiple ``ASSISTANT_MESSAGE`` events per phase (one per
    text block streamed before tools, plus the final answer), so we accumulate
    them as lists and let the renderer join them — overwriting would silently
    drop narrative text.

    A ToolCall is::

        {
            "tool_name": str,
            "sql": str | None,
            "plotly_spec": dict | None,
            "chart_title": str | None,
            "error": str | None,
            "raw_sql": str | None,  # SQL as executed, not reformatted
            "input": dict,  # tool input, with the unresolved chart spec
            "table_html": str | None,
        }
    """
    turns: list[dict[str, Any]] = []
    user_count = -1
    current: dict[str, Any] | None = None
    pending_start: dict[str, Any] | None = None
    pending_result: dict[str, Any] | None = None

    for evt in events:
        etype = evt.get("event")
        data = evt.get("data") or {}

        if etype == EventType.USER_MESSAGE:
            if current is not None:
                turns.append(current)
            user_count += 1
            if user_count in exclude_indices:
                current = None
            else:
                current = {
                    "index": user_count,
                    "question": data.get("text", ""),
                    "intro_texts": [],
                    "final_texts": [],
                    "tool_calls": [],
                    "provenance": None,
                }
            pending_start = None
            pending_result = None
            continue

        if current is None:
            continue

        match etype:
            case EventType.ASSISTANT_MESSAGE:
                text = data.get("text", "")
                if not text:
                    continue
                # Bucket by phase: text emitted before any tool call is intro
                # narrative; text emitted after is the final answer.
                if not current["tool_calls"]:
                    current["intro_texts"].append(text)
                else:
                    current["final_texts"].append(text)
            case EventType.PROVENANCE:
                current["provenance"] = data
            case EventType.TOOL_START:
                pending_start = data
                pending_result = None
            case EventType.TOOL_RESULT:
                pending_result = data
            case EventType.TOOL_DONE:
                tool_name = (pending_start or {}).get("tool") or data.get("tool") or "tool"
                sql = (
                    data.get("formatted_sql")
                    or data.get("sql")
                    or ((pending_start or {}).get("input") or {}).get("sql")
                )
                spec = None
                chart_title = None
                if pending_result:
                    spec = pending_result.get("plotly_spec") or pending_result.get("plotlySpec")
                    chart_title = pending_result.get("title")
                current["tool_calls"].append(
                    {
                        "tool_name": tool_name,
                        "sql": sql,
                        "plotly_spec": spec,
                        "chart_title": chart_title,
                        "error": data.get("error"),
                        "raw_sql": data.get("sql")
                        or ((pending_start or {}).get("input") or {}).get("sql"),
                        "input": (pending_start or {}).get("input") or {},
                        "table_html": (pending_result or {}).get("html") or None,
                    }
                )
                pending_start = None
                pending_result = None

    if current is not None:
        turns.append(current)
    return turns


def _group_events_for_bundle(  # noqa: C901
    events: list[dict[str, Any]],
    exclude_indices: set[int],
) -> list[dict[str, Any]]:
    """Collect turn data for bundle export.

    Unlike the Python export helper, this tolerates partial event sequences:
    if a session contains ``TOOL_RESULT`` without a later ``TOOL_DONE``, the
    result still lands in the bundle.
    """
    turns: list[dict[str, Any]] = []
    user_count = -1
    current: dict[str, Any] | None = None
    pending_call: dict[str, Any] | None = None

    def flush_pending() -> None:
        nonlocal pending_call
        if current is not None and pending_call is not None:
            current["tool_calls"].append(pending_call)
        pending_call = None

    def new_tool_call(tool_name: str = "tool") -> dict[str, Any]:
        return {
            "tool_name": tool_name,
            "sql": None,
            "formatted_sql": None,
            "table_html": None,
            "plotly_spec": None,
            "chart_title": None,
            "error": None,
        }

    for evt in events:
        etype = evt.get("event")
        data = evt.get("data") or {}

        if etype == EventType.USER_MESSAGE:
            flush_pending()
            if current is not None:
                turns.append(current)
            user_count += 1
            if user_count in exclude_indices:
                current = None
            else:
                current = {
                    "index": user_count,
                    "question": data.get("text", ""),
                    "assistant_messages": [],
                    "tool_calls": [],
                    "provenance": None,
                }
            continue

        if current is None:
            continue

        match etype:
            case EventType.ASSISTANT_MESSAGE:
                text = data.get("text", "")
                if text:
                    current["assistant_messages"].append(text)
            case EventType.TOOL_START:
                flush_pending()
                call = new_tool_call(data.get("tool") or "tool")
                call["sql"] = ((data.get("input") or {}).get("sql")) or None
                pending_call = call
            case EventType.TOOL_RESULT:
                call = pending_call or new_tool_call()
                if data.get("type") == "chart":
                    call["plotly_spec"] = data.get("plotly_spec") or data.get("plotlySpec")
                    call["chart_title"] = data.get("title")
                else:
                    call["table_html"] = data.get("html") or None
                pending_call = call
            case EventType.TOOL_DONE:
                call = pending_call or new_tool_call(data.get("tool") or "tool")
                call["tool_name"] = data.get("tool") or call["tool_name"]
                call["formatted_sql"] = data.get("formatted_sql") or data.get("sql")
                call["sql"] = call["formatted_sql"] or call["sql"]
                call["error"] = data.get("error")
                pending_call = call
                flush_pending()
            case EventType.PROVENANCE:
                current["provenance"] = data

    flush_pending()
    if current is not None:
        turns.append(current)
    return turns


def _python_tool_call_context(
    turn_number: int, index_in_turn: int | None, call: dict[str, Any]
) -> dict[str, Any]:
    """Build the Mustache context for one SQL / chart tool call."""
    suffix = f"_{index_in_turn}" if index_in_turn is not None else ""
    name = f"{turn_number}{suffix}"
    spec = call.get("plotly_spec")
    chart_title = call.get("chart_title") or f"turn {turn_number}{suffix}"
    is_map = is_deck_spec(spec) or call.get("tool_name") == "visualize_map"
    layers = (spec.get("layers") or []) if spec and is_deck_spec(spec) else []
    return {
        "name": name,
        "turn_number": turn_number,
        "suffix": suffix,
        "has_error": bool(call.get("error")),
        "error_short": _shorten_for_header(call.get("error") or ""),
        # A map's "sql" is several statements joined for display, so it is written
        # out one layer at a time instead.
        "has_sql": bool(call.get("sql")) and not is_map,
        "has_map": bool(layers),
        "map_layers": [
            {
                "layer_name": f"{name}_layer_{i}",
                "layer_number": i,
                "layer_type": layer.get("type") or "",
                "layer_sql": str(layer.get("sql") or "").rstrip(),
            }
            for i, layer in enumerate(layers, start=1)
        ],
        # Mustache emits the literal SQL between triple-quote fences, so strip
        # any trailing whitespace to keep the closing fence flush.
        "sql_text": (call.get("sql") or "").rstrip(),
        "has_chart": bool(spec) and not is_map,
        # Embed the spec as a JSON string the user can re-edit. Escape any
        # accidental triple-quotes so the surrounding `r"""..."""` stays valid.
        "chart_spec_json": (
            json.dumps(spec, ensure_ascii=False, indent=2).replace('"""', '\\"\\"\\"')
            if spec and not is_map
            else ""
        ),
        "chart_title_short": _shorten_for_header(chart_title),
    }


def _python_turn_context(turn: dict[str, Any]) -> dict[str, Any] | None:
    """Build the Mustache context for one turn, or None if nothing to render."""
    runnable = [c for c in turn.get("tool_calls", []) if c.get("sql") or c.get("plotly_spec")]
    # Each phase can carry multiple ASSISTANT_MESSAGE events; preserve them all
    # by concatenating with a blank line so paragraph boundaries survive in the
    # rendered comment block.
    intro = _wrap_as_comments("\n\n".join(turn.get("intro_texts") or []))
    final = _wrap_as_comments("\n\n".join(turn.get("final_texts") or []), prefix="# Assistant: ")
    if not runnable and not intro and not final:
        return None
    multi = len(runnable) > 1
    return {
        "turn_number": turn["index"] + 1,
        "header_question": _shorten_for_header(turn.get("question") or ""),
        "intro_comments": intro,
        "tool_calls": [
            _python_tool_call_context(turn["index"] + 1, i if multi else None, call)
            for i, call in enumerate(runnable, start=1)
        ],
        "final_comments": final,
    }


def export_session_python(
    events: list[dict[str, Any]],
    *,
    title: str = "datasight session",
    db_path: str = "",
    db_mode: str = "duckdb",
    exclude_indices: set[int] | None = None,
) -> str:
    """Render conversation events as a runnable, hand-editable Python script.

    Each turn becomes a labelled section with the user question as a comment,
    SQL as a top-of-section ``SQL_N`` constant (the obvious thing to tweak),
    and any Plotly chart embedded as a JSON string fed into ``go.Figure``.
    The output script accepts ``--db`` and ``--output-dir`` so the user can
    move it between machines or redirect chart output without editing.

    Parameters
    ----------
    events:
        Event log from a session (same shape as stored in ``conversations/``).
    title:
        Used in the script's docstring for traceability.
    db_path:
        Default value baked into the script as ``DEFAULT_DB_PATH``. The user
        can override at runtime with ``--db``.
    db_mode:
        ``"duckdb"`` (default), ``"sqlite"``, or another value (renders a
        scaffold whose ``run_sql`` raises NotImplementedError).
    exclude_indices:
        Optional set of 0-based turn indices to skip — same semantics as
        ``export_session_html``.

    Returns
    -------
    The complete script text.
    """
    exclude = exclude_indices or set()
    turns = _group_events_into_turns(events, exclude)
    contexts = [_python_turn_context(t) for t in turns]
    return render_template(
        "export_session_python",
        {
            "title": (title or "datasight session").replace('"""', "'''"),
            "default_db_path_repr": repr(db_path),
            "db_mode": db_mode,
            "is_duckdb": db_mode == "duckdb",
            "is_sqlite": db_mode == "sqlite",
            "is_unknown_mode": db_mode not in ("duckdb", "sqlite"),
            "turns": [c for c in contexts if c is not None],
        },
    )


class _HTMLTableParser(HTMLParser):
    """Minimal HTML table parser for exported result tables."""

    def __init__(self) -> None:
        super().__init__()
        self.in_row = False
        self.in_cell = False
        self.current_row: list[str] = []
        self.current_cell: list[str] = []
        self.rows: list[list[str]] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:  # noqa: ARG002
        if tag == "tr":
            self.in_row = True
            self.current_row = []
        elif tag in {"td", "th"} and self.in_row:
            self.in_cell = True
            self.current_cell = []

    def handle_data(self, data: str) -> None:
        if self.in_cell:
            self.current_cell.append(data)

    def handle_endtag(self, tag: str) -> None:
        if tag in {"td", "th"} and self.in_cell:
            text = unescape("".join(self.current_cell).strip())
            self.current_row.append(text)
            self.current_cell = []
            self.in_cell = False
        elif tag == "tr" and self.in_row:
            if self.current_row:
                self.rows.append(self.current_row)
            self.current_row = []
            self.in_row = False


def _sanitize_csv_cell(value: str) -> str:
    """Defuse spreadsheet formula interpretation in exported CSV cells."""
    if value and value[0] in ("=", "+", "-", "@"):
        return f"'{value}"
    return value


def _table_html_to_csv(table_html: str) -> str:
    """Convert exported HTML table markup into CSV text."""
    parser = _HTMLTableParser()
    parser.feed(table_html)
    if not parser.rows:
        return ""
    out = StringIO()
    writer = csv.writer(out, lineterminator="\n")
    writer.writerows([[_sanitize_csv_cell(cell) for cell in row] for row in parser.rows])
    return out.getvalue()


def _bundle_filename(prefix: str, turn_number: int, ordinal: int, suffix: str) -> str:
    return f"{prefix}/turn-{turn_number:02d}-{ordinal:02d}.{suffix}"


def _build_bundle_metadata(
    *,
    events: list[dict[str, Any]],
    turns: list[dict[str, Any]],
    title: str,
    session_id: str,
    db_mode: str,
    db_path: str,
    exclude_indices: set[int],
    include: list[str],
    files: list[dict[str, Any]],
    exported_at: str,
) -> tuple[dict[str, Any], dict[str, Any]]:
    warnings = [
        warning
        for turn in turns
        for warning in ((turn.get("provenance") or {}).get("warnings") or [])
    ]
    manifest = {
        "schema_version": BUNDLE_MANIFEST_VERSION,
        "export_type": "datasight_bundle",
        "datasight_version": __version__,
        "session_id": session_id,
        "title": title,
        "exported_at": exported_at,
        "db_mode": db_mode,
        "db_path": db_path,
        "included_artifacts": include,
        "excluded_turn_indices": sorted(exclude_indices),
        "turn_count": len(turns),
        "warning_count": len(warnings),
        "files": files,
    }
    metadata = {
        "session_id": session_id,
        "title": title,
        "exported_at": exported_at,
        "db_mode": db_mode,
        "db_path": db_path,
        "excluded_turn_indices": sorted(exclude_indices),
        "events": events,
        "turns": turns,
    }
    return manifest, metadata


def export_session_bundle(  # noqa: C901
    events: list[dict[str, Any]],
    *,
    title: str = "datasight session",
    session_id: str = "",
    db_path: str = "",
    db_mode: str = "duckdb",
    exclude_indices: set[int] | None = None,
    include: list[str] | set[str] | None = None,
    street_basemap: bool = False,
) -> bytes:
    """Build a portable zip bundle for a saved session."""
    exclude = exclude_indices or set()
    includes = normalize_bundle_includes(include)
    turns = _group_events_for_bundle(events, exclude)
    exported_at = datetime.now(timezone.utc).isoformat()

    files: list[dict[str, Any]] = []
    payloads: list[tuple[str, bytes]] = []

    def add_file(path: str, content: str | bytes, artifact_type: str) -> None:
        raw = content.encode("utf-8") if isinstance(content, str) else content
        payloads.append((path, raw))
        files.append({"path": path, "type": artifact_type, "bytes": len(raw)})

    if "html" in includes:
        add_file(
            "report/session.html",
            export_session_html(
                events, title=title, exclude_indices=exclude, street_basemap=street_basemap
            ),
            "html",
        )

    if "python" in includes:
        add_file(
            "python/reproduce.py",
            export_session_python(
                events,
                title=title,
                db_path=db_path,
                db_mode=db_mode,
                exclude_indices=exclude,
            ),
            "python",
        )

    for turn in turns:
        turn_number = turn["index"] + 1
        tool_ordinal = 0
        chart_ordinal = 0
        result_ordinal = 0
        for call in turn.get("tool_calls", []):
            sql_text = call.get("sql")
            if "sql" in includes and sql_text:
                tool_ordinal += 1
                add_file(
                    _bundle_filename("sql", turn_number, tool_ordinal, "sql"),
                    sql_text.rstrip() + "\n",
                    "sql",
                )
            if "charts" in includes and call.get("plotly_spec") is not None:
                chart_ordinal += 1
                add_file(
                    _bundle_filename("charts", turn_number, chart_ordinal, "json"),
                    json.dumps(call["plotly_spec"], ensure_ascii=False, indent=2) + "\n",
                    "charts",
                )
            if "csv" in includes and call.get("table_html"):
                result_ordinal += 1
                add_file(
                    _bundle_filename("results", turn_number, result_ordinal, "csv"),
                    _table_html_to_csv(call["table_html"]),
                    "csv",
                )

    if "metadata" in includes:
        _, metadata = _build_bundle_metadata(
            events=events,
            turns=turns,
            title=title,
            session_id=session_id,
            db_mode=db_mode,
            db_path=db_path,
            exclude_indices=exclude,
            include=includes,
            files=files,
            exported_at=exported_at,
        )
        add_file(
            "metadata/session.json",
            json.dumps(metadata, ensure_ascii=False, indent=2) + "\n",
            "metadata",
        )
    manifest, _ = _build_bundle_metadata(
        events=events,
        turns=turns,
        title=title,
        session_id=session_id,
        db_mode=db_mode,
        db_path=db_path,
        exclude_indices=exclude,
        include=includes,
        files=files,
        exported_at=exported_at,
    )
    add_file(
        "manifest.json", json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", "manifest"
    )

    buffer = BytesIO()
    with zipfile.ZipFile(buffer, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for path, content in payloads:
            zf.writestr(path, content)
    return buffer.getvalue()


def _extract_plotly_spec(srcdoc: str) -> dict[str, Any] | None:
    """Extract the Plotly spec JSON from a chart iframe's srcdoc."""
    if match := re.search(r"var spec = ({.*?});", srcdoc, re.DOTALL):
        try:
            return json.loads(match.group(1))
        except json.JSONDecodeError:
            return None
    return None


def _build_dashboard_cards(  # noqa: C901
    items: list[dict[str, Any]],
    *,
    street_basemap: bool = False,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Build card data and chart specs for dashboard export.

    Returns (cards_list, chart_specs_list).
    """
    chart_specs: list[dict[str, Any]] = []
    cards: list[dict[str, Any]] = []

    for idx, item in enumerate(items):
        item_type = item.get("type", "table")
        item_title = item.get("title", "")
        source_meta = item.get("source_meta") or {}

        card: dict[str, Any] = {
            "idx": idx,
            "card_title": item_title if item_title else None,  # Let Mustache escape
        }

        if item_type == "chart":
            # Prefer render_plotly_spec — it has actual data arrays bound in.
            # Otherwise extract a bound spec from a fully-rendered html (the
            # template-driven dashboard apply path ships chart html). Only
            # fall through to plotly_spec last, since it can be the unbound
            # template (e.g. x: "column_name") that Plotly cannot render.
            spec = item.get("render_plotly_spec")
            if not isinstance(spec, dict):
                spec = _extract_plotly_spec(item.get("html", ""))
            # An explicit null means the last run had no rows to draw.
            emptied = "render_plotly_spec" in item and item["render_plotly_spec"] is None
            if not isinstance(spec, dict) and not emptied:
                candidate = item.get("plotly_spec")
                spec = candidate if isinstance(candidate, dict) else None
            if spec and is_deck_spec(spec):
                card["is_iframe"] = True
                card["html"] = escape_html_attr(
                    build_chart_html(
                        spec,
                        str(item_title or spec.get("title") or "Map"),
                        street_basemap=street_basemap,
                    )
                )
            elif spec:
                chart_specs.append({"idx": idx, "spec": spec})
                card["is_chart"] = True
            else:
                # Fallback to iframe if no spec is available
                card["is_iframe"] = True
                card["html"] = escape_html_attr(
                    item.get("html") or ("<p>No rows to display.</p>" if emptied else "")
                )
        elif item_type == "note":
            card["is_note"] = True
            card["markdown"] = escape_html_attr(item.get("markdown", ""))
        elif item_type == "section":
            card["is_section"] = True
            card["markdown"] = escape_html_attr(item.get("markdown", ""))
        else:
            # Table
            card["is_table"] = True
            card["html"] = item.get("html", "")

        if source_meta and item_type in {"chart", "table"}:
            rows = [
                {"label": "Question", "value": source_meta.get("question", "")},
                {"label": "Tool", "value": source_meta.get("tool", "")},
                {
                    "label": "Rows",
                    "value": (
                        str(source_meta["row_count"])
                        if source_meta.get("row_count") is not None
                        else ""
                    ),
                },
                {
                    "label": "Columns",
                    "value": (
                        str(source_meta["column_count"])
                        if source_meta.get("column_count") is not None
                        else ""
                    ),
                },
                {
                    "label": "Execution",
                    "value": (
                        f"{round(source_meta['execution_time_ms'])} ms"
                        if source_meta.get("execution_time_ms") is not None
                        else ""
                    ),
                },
                {"label": "Chart", "value": source_meta.get("chart_type", "")},
            ]
            card["has_source_meta"] = True
            card["source_rows"] = [row for row in rows if row["value"]]
            if source_meta.get("sql"):
                card["source_sql"] = source_meta["sql"]
            if source_meta.get("error"):
                card["source_error"] = source_meta["error"]

        cards.append(card)

    return cards, chart_specs


_OPERATOR_SYMBOLS = {
    "eq": "=",
    "neq": "≠",
    "gt": ">",
    "gte": "≥",
    "lt": "<",
    "lte": "≤",
    "contains": "contains",
    "in": "in",
}


def _format_filter_value(value: Any) -> str:
    if isinstance(value, list):
        return ", ".join(str(v) for v in value)
    return str(value)


def _format_filter_scope(scope: Any) -> str:
    if not isinstance(scope, dict) or scope.get("type") != "cards":
        return ""
    card_ids = scope.get("cardIds") or []
    if not isinstance(card_ids, list):
        return ""
    n = len(card_ids)
    if n == 0:
        return "no cards"
    return f"{n} card{'' if n == 1 else 's'}"


def _build_filter_chips(filters: list[dict[str, Any]]) -> list[dict[str, Any]]:
    chips = []
    for f in filters:
        column = f.get("column")
        if not column:
            continue
        operator = _OPERATOR_SYMBOLS.get(f.get("operator", "eq"), f.get("operator", "="))
        value = _format_filter_value(f.get("value"))
        scope = _format_filter_scope(f.get("scope"))
        chips.append(
            {
                "column": column,
                "operator": operator,
                "value": value,
                "scope": scope,
                "has_scope": bool(scope),
            }
        )
    return chips


def export_dashboard_html(
    items: list[dict[str, Any]],
    title: str = "",
    columns: int = 2,
    filters: list[dict[str, Any]] | None = None,
    *,
    street_basemap: bool = False,
) -> str:
    """Render dashboard items as a self-contained HTML page with unified Plotly.

    Parameters
    ----------
    items:
        List of dashboard item dicts with keys:
        - type: "chart" or "table"
        - html: For charts, the iframe srcdoc; for tables, the HTML content
        - title: Optional card title
    title:
        Page heading shown above the cards. Empty (default) skips the heading
        — the export carries no title unless the user supplies one.
    columns:
        Number of grid columns (1, 2, or 3).

    Returns
    -------
    A complete HTML string.
    """
    cards, chart_specs = _build_dashboard_cards(items, street_basemap=street_basemap)
    filter_chips = _build_filter_chips(filters or [])

    return render_template(
        "export_dashboard",
        {
            "title": title,  # Let Mustache escape via {{title}}.
            # has_title gates the <h1> via {{#has_title}}...{{/has_title}}. Using
            # the title string itself as the section condition would push it as a
            # new context — {{title}} inside would then resolve to str.title.
            "has_title": bool(title),
            # Browser tab title can't be empty without looking broken — fall back to
            # a neutral label that doesn't editorialize about datasight.
            "html_title": title or "Dashboard",
            "plotly_cdn": PLOTLY_CDN,
            "marked_cdn": MARKED_CDN,
            "dompurify_cdn": DOMPURIFY_CDN,
            "columns": columns,
            "cards": cards,
            "chart_specs_json": json_for_script(chart_specs),
            "has_filters": bool(filter_chips),
            "filter_chips": filter_chips,
        },
    )


# ---------------------------------------------------------------------------
# Interactive session export (DuckDB WASM)
# ---------------------------------------------------------------------------


def _encode_parquet(df: pd.DataFrame) -> str:
    buffer = BytesIO()
    df.to_parquet(buffer, compression="zstd", index=False)
    return base64.b64encode(buffer.getvalue()).decode("ascii")


def _input_chart_spec(call: dict[str, Any]) -> dict[str, Any] | None:
    """Return the unresolved chart spec the LLM wrote, with column names in it."""
    spec = call["input"].get("plotly_spec")
    if isinstance(spec, str):
        try:
            spec = json.loads(spec)
        except json.JSONDecodeError:
            return None
    return spec if isinstance(spec, dict) else None


def _resolve_call_spec(
    call: dict[str, Any], spec: dict[str, Any], frames: list[pd.DataFrame]
) -> dict[str, Any]:
    """Resolve a chart or map spec against freshly queried rows."""
    if is_deck_spec(spec):
        layers = [layer for layer in spec.get("layers") or [] if isinstance(layer, dict)]
        return {
            **spec,
            "layers": [resolve_map_layer(layer, df) for layer, df in zip(layers, frames)],
        }
    resolved = resolve_plotly_spec(spec, frames[0])
    title = call["input"].get("title") or call.get("chart_title")
    if title:
        resolved["layout"] = {"title": title, **(resolved.get("layout") or {})}
    return resolved


class _InteractiveExporter:
    """Re-runs a session's queries and collects the results to embed."""

    def __init__(
        self,
        run_sql: RunSql,
        *,
        schema_map: dict[str, set[str]] | None,
        dialect: str,
        measure_rules: dict[tuple[str, str], MeasureAggregationRule] | None,
        max_rows: int,
        max_embed_mb: float,
        street_basemap: bool,
    ) -> None:
        self._run_sql = run_sql
        self._schema_map = schema_map
        self._dialect = dialect
        self._measure_rules = measure_rules
        self._max_rows = max_rows
        self._max_embed_mb = max_embed_mb
        self._street_basemap = street_basemap
        self._embedded_bytes = 0
        self.blobs: list[dict[str, Any]] = []  # {"name", "data"} per embedded result
        self.cards: list[dict[str, Any]] = []  # data for the page script

    async def _query(self, sql: str) -> tuple[pd.DataFrame, str | None]:
        """Run one query. Raises ValueError with the reason the card stays static."""
        # Saved sessions can be imported from someone else, and not every database
        # connection is read-only, so never re-run anything but a plain query.
        if not is_read_only_query(sql, self._dialect):
            msg = "Not re-run: only a single read-only SELECT query is re-run at export."
            raise ValueError(msg)
        result = await execute_sql_with_validation(
            sql, self._run_sql, self._schema_map, self._dialect, self._measure_rules
        )
        error = result.validation_error or result.error
        if error or result.df is None:
            msg = f"The query failed at export: {error or 'no result'}"
            raise ValueError(msg)
        if len(result.df) > self._max_rows:
            msg = (
                f"Not interactive: the result has {len(result.df):,} rows; "
                f"the limit is {self._max_rows:,}."
            )
            raise ValueError(msg)
        warning = None
        if result.truncated:
            warning = f"Partial result: {result.truncation_reason or 'truncated by the client'}"
        return result.df, warning

    async def _embed(self, queries: list[str]) -> tuple[list[pd.DataFrame], list[str], list[str]]:
        """Run and encode a card's queries. A card is embedded whole or not at all."""
        frames: list[pd.DataFrame] = []
        encoded: list[str] = []
        warnings: list[str] = []
        for sql in queries:
            df, warning = await self._query(sql)
            frames.append(df)
            if warning:
                warnings.append(warning)
            try:
                encoded.append(await asyncio.to_thread(_encode_parquet, df))
            except Exception as exc:  # pyarrow raises many types for odd columns
                msg = f"Not interactive: the result can't be stored as Parquet ({exc})."
                raise ValueError(msg) from exc
        size = sum(map(len, encoded))
        if self._embedded_bytes + size > self._max_embed_mb * 1024 * 1024:
            msg = (
                f"Not interactive: the result needs {size / 1024 / 1024:.1f} MB, which would "
                f"take the file past its {self._max_embed_mb:g} MB limit."
            )
            raise ValueError(msg)
        self._embedded_bytes += size
        return frames, encoded, warnings

    async def card(self, call: dict[str, Any]) -> dict[str, Any]:
        """Build the template context for one tool call."""
        context: dict[str, Any] = {
            "sql": call.get("sql") or "",
            "has_sql": bool(call.get("sql")),
            "is_interactive": False,
            "has_static_chart": False,
            "has_static_table": False,
            "notes": [],
        }
        stored_spec = call.get("plotly_spec")
        try:
            if call.get("error"):
                msg = f"This query failed when it was first run: {call['error']}"
                raise ValueError(msg)
            spec = _input_chart_spec(call) if isinstance(stored_spec, dict) else None
            if isinstance(stored_spec, dict) and spec is None:
                msg = "Not interactive: the chart's column mapping was not saved."
                raise ValueError(msg)
            queries = item_queries({"sql": call.get("raw_sql"), "plotly_spec": spec})
            if not queries:
                msg = "Not interactive: no SQL was saved with this result."
                raise ValueError(msg)
            frames, encoded, warnings = await self._embed(queries)
        except ValueError as exc:
            context["notes"] = [str(exc)]
            if isinstance(stored_spec, dict):
                context["has_static_chart"] = True
                context["static_chart"] = escape_html_attr(
                    build_chart_html(
                        stored_spec,
                        str(call.get("chart_title") or "Chart"),
                        street_basemap=self._street_basemap,
                    )
                )
            elif call.get("table_html"):
                context["has_static_table"] = True
                context["static_table"] = call["table_html"]
            return context

        resolved = None
        if spec is not None:
            try:
                resolved = await asyncio.to_thread(_resolve_call_spec, call, spec, frames)
                # The page parses every card's data at once, so one bad value breaks all.
                json.dumps([spec, resolved], allow_nan=False)
            except Exception as exc:  # the spec came from the LLM; keep the table
                resolved = None
                warnings.append(f"The chart could not be drawn from the current data: {exc}")

        first = len(self.blobs) + 1
        results = [
            {"n": first + i, "name": f"result_{first + i}", "rows": f"{len(df):,}"}
            for i, df in enumerate(frames)
        ]
        self.blobs.extend(
            {"name": result["name"], "data": data} for result, data in zip(results, encoded)
        )
        self.cards.append(
            {
                "id": first,
                "results": [result["n"] for result in results],
                "input_spec": spec if resolved is not None else None,
                "spec": resolved,
                "colors": stable_category_colors(frames[0], resolved),
            }
        )
        context.update(
            {
                "is_interactive": True,
                "id": first,
                "has_visual": resolved is not None,
                "notes": warnings,
                "results": [
                    {**result, "table_html": df_to_html_table(df)}
                    for result, df in zip(results, frames)
                ],
            }
        )
        return context


async def export_session_interactive(
    events: list[dict[str, Any]],
    run_sql: RunSql,
    *,
    title: str = "datasight session",
    exclude_indices: set[int] | None = None,
    schema_map: dict[str, set[str]] | None = None,
    dialect: str = "duckdb",
    measure_rules: dict[tuple[str, str], MeasureAggregationRule] | None = None,
    max_rows: int = DEFAULT_MAX_ROWS_PER_RESULT,
    max_embed_mb: float = DEFAULT_MAX_EMBED_MB,
    street_basemap: bool = False,
) -> str:
    """Render a session as one HTML page whose results can be queried in the browser.

    Stored events hold only the first rows of each result, so every query is run
    again: the page shows the database as it is now. A result that can't be embedded
    (over a limit, or its query fails) keeps its stored rendering, with a note.

    Parameters
    ----------
    events:
        Event log from a session.
    run_sql:
        Async function that executes SQL and returns a DataFrame.
    max_rows:
        Largest result, in rows, to embed.
    max_embed_mb:
        Total size of the embedded data, in MB, after which results stay static.
    street_basemap:
        Draw maps on CARTO's street map, which tells CARTO the area shown.

    Returns
    -------
    A complete HTML string. Raises FileNotFoundError if the frontend is not built.
    """
    page_script = inline_frontend_script("interactiveSession.js")
    if not page_script:
        msg = "Frontend assets not found. Run scripts/build-frontend.sh first."
        raise FileNotFoundError(msg)

    exporter = _InteractiveExporter(
        run_sql,
        schema_map=schema_map,
        dialect=dialect,
        measure_rules=measure_rules,
        max_rows=max_rows,
        max_embed_mb=max_embed_mb,
        street_basemap=street_basemap,
    )
    turns = []
    for turn in _group_events_into_turns(events, exclude_indices or set()):
        turns.append(
            {
                "question": turn["question"],
                "intro": [{"text": escape_html_attr(t)} for t in turn["intro_texts"]],
                "cards": [await exporter.card(call) for call in turn["tool_calls"]],
                "final": [{"text": escape_html_attr(t)} for t in turn["final_texts"]],
                "has_provenance": turn["provenance"] is not None,
                "provenance": _format_provenance(turn["provenance"] or {}),
            }
        )

    config = {
        "cards": exporter.cards,
        "results": [blob["name"] for blob in exporter.blobs],
        "duckdb_url": DUCKDB_WASM_CDN,
        "maplibre_url": MAPLIBRE_CDN,
        "street_basemap": street_basemap,
    }
    has_maps = any(is_deck_spec(card["spec"]) for card in exporter.cards)
    return await asyncio.to_thread(
        render_template,
        "export_interactive",
        {
            "title": title,
            "exported_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
            "hljs_css": HLJS_CSS,
            "hljs_cdn": HLJS_CDN,
            "hljs_sql_cdn": HLJS_SQL_CDN,
            "marked_cdn": MARKED_CDN,
            "dompurify_cdn": DOMPURIFY_CDN,
            "plotly_cdn": PLOTLY_CDN,
            "deck_cdn": DECK_CDN,
            "maplibre_css": MAPLIBRE_CSS,
            "has_maps": has_maps,
            "map_renderer": inline_frontend_script("renderDeckMap.js") if has_maps else "",
            "page_script": page_script,
            "turns": turns,
            "has_results": bool(exporter.blobs),
            "result_names": ", ".join(blob["name"] for blob in exporter.blobs),
            "blobs": exporter.blobs,
            "config_json": json_for_script(config),
        },
    )
