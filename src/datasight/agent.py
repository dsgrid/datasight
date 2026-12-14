"""
Shared agent loop for datasight.

Provides a reusable LLM agent loop that handles tool execution, SQL
validation, and multi-turn conversations. Used by both the web UI
(streaming via SSE) and the headless CLI.
"""

from __future__ import annotations

import asyncio
import json
import re
import time
from decimal import Decimal
from hashlib import blake2b
from collections.abc import AsyncGenerator, Callable
from contextlib import aclosing
from dataclasses import dataclass, field
from typing import Any

import numpy as np
import pandas as pd
from loguru import logger

from datasight.chart import build_chart_html
from datasight.cost import build_cost_data
from datasight.exceptions import LLMResponseError, QueryError, QueryTimeoutError
from datasight.llm import (
    DEFAULT_MAX_OUTPUT_TOKENS,
    LLMClient,
    REASONING_BLOCK_TYPES,
    LLMResponse,
    TextBlock,
    ToolUseBlock,
    Usage,
    serialize_content,
)
from datasight.prompts import WEB_TOOLS
from datasight.query_log import QueryLogger
from datasight.runner import RunSql
from datasight.sql_validation import validate_sql
from datasight.sql_validation import MeasureAggregationRule
from datasight.templating import escape_html


# ---------------------------------------------------------------------------
# Data helpers (shared with web app)
# ---------------------------------------------------------------------------


_CATEGORY_COLOR_PALETTE = [
    "#1f77b4",
    "#ff7f0e",
    "#2ca02c",
    "#d62728",
    "#9467bd",
    "#8c564b",
    "#e377c2",
    "#7f7f7f",
    "#bcbd22",
    "#17becf",
    "#4e79a7",
    "#f28e2b",
    "#59a14f",
    "#e15759",
    "#76b7b2",
    "#edc948",
    "#b07aa1",
    "#ff9da7",
    "#9c755f",
    "#bab0ac",
]

_ENERGY_CATEGORY_COLORS = {
    "coal": "#4b5563",
    "col": "#4b5563",
    "naturalgas": "#f28e2b",
    "naturalgasfired": "#f28e2b",
    "gas": "#f28e2b",
    "ng": "#f28e2b",
    "nuclear": "#9467bd",
    "nuc": "#9467bd",
    "hydro": "#1f77b4",
    "hydroelectric": "#1f77b4",
    "water": "#1f77b4",
    "wind": "#17becf",
    "wnd": "#17becf",
    "solar": "#edc948",
    "sun": "#edc948",
    "petroleum": "#8c564b",
    "oil": "#8c564b",
    "pet": "#8c564b",
    "biomass": "#59a14f",
    "bio": "#59a14f",
    "geothermal": "#d62728",
    "geo": "#d62728",
    "other": "#7f7f7f",
    "oth": "#7f7f7f",
    "unknown": "#bab0ac",
}


def _normalize_category_key(value: Any) -> str:
    return re.sub(r"[^a-z0-9]+", "", str(value).lower())


def _stable_category_color(value: Any) -> str:
    key = _normalize_category_key(value)
    if key in _ENERGY_CATEGORY_COLORS:
        return _ENERGY_CATEGORY_COLORS[key]
    digest = blake2b(key.encode("utf-8"), digest_size=2).digest()
    idx = int.from_bytes(digest, "big") % len(_CATEGORY_COLOR_PALETTE)
    return _CATEGORY_COLOR_PALETTE[idx]


def _is_numeric_or_date_like(value: Any) -> bool:
    text = str(value).strip()
    if not text:
        return False
    if re.fullmatch(r"-?\d+(\.\d+)?", text):
        return True
    return re.fullmatch(r"\d{4}([-/]\d{1,2}([-/]\d{1,2})?)?", text) is not None


def _has_color(container: Any, key: str = "color") -> bool:
    return isinstance(container, dict) and key in container and container[key] not in (None, "")


def apply_consistent_category_colors(spec: dict[str, Any]) -> dict[str, Any]:  # noqa: C901
    """Add deterministic colors to Plotly traces where no color is explicit."""
    for trace in spec.get("data", []):
        if not isinstance(trace, dict):
            continue

        trace_type = str(trace.get("type") or "").lower()
        marker = trace.get("marker")
        if not isinstance(marker, dict):
            marker = {}

        name = trace.get("name")
        if name not in (None, ""):
            color = _stable_category_color(name)
            if trace_type in {"scatter", "line"}:
                line = trace.get("line")
                if not isinstance(line, dict):
                    line = {}
                if not _has_color(line):
                    line["color"] = color
                    trace["line"] = line
                if not _has_color(marker):
                    marker["color"] = color
                    trace["marker"] = marker
            elif trace_type != "pie" and not _has_color(marker):
                marker["color"] = color
                trace["marker"] = marker

        labels = trace.get("labels")
        if trace_type == "pie" and isinstance(labels, list):
            if not _has_color(marker, "colors"):
                marker["colors"] = [_stable_category_color(label) for label in labels]
                trace["marker"] = marker

        x_values = trace.get("x")
        if (
            trace_type == "bar"
            and name in (None, "")
            and isinstance(x_values, list)
            and x_values
            and not all(_is_numeric_or_date_like(value) for value in x_values)
            and not _has_color(marker)
        ):
            marker["color"] = [_stable_category_color(value) for value in x_values]
            trace["marker"] = marker

    return spec


def stable_category_colors(
    df: pd.DataFrame, spec: dict[str, Any] | None = None, max_values: int = 500
) -> dict[str, str]:
    """Return the color of every category in a result's text columns.

    Also covers the names and categories a resolved Plotly ``spec`` shows, which can
    be literal, numeric or past ``max_values``. Lets an exported page color
    re-queried charts without porting the color hash.
    """
    colors: dict[str, str] = {}
    for trace in (spec or {}).get("data") or []:
        shown = [trace.get("name")]
        for key in ("x", "labels"):
            if isinstance(trace.get(key), list) and trace.get("type") in ("bar", "pie"):
                shown.extend(trace[key])
        for value in shown:
            if value not in (None, ""):
                color = _stable_category_color(value)
                colors[str(value)] = color
                # JavaScript prints whole floats without ".0".
                colors.setdefault(re.sub(r"^(-?\d+)\.0$", r"\1", str(value)), color)
    for col in df.columns:
        series = df[col]
        if pd.api.types.is_numeric_dtype(series) or pd.api.types.is_datetime64_any_dtype(series):
            continue
        for value in series.dropna().astype(str).unique()[:max_values]:
            colors[value] = _stable_category_color(value)
    return colors


def coerce_dates(df: pd.DataFrame) -> pd.DataFrame:
    """Try to parse object columns that look like dates into datetime."""
    df = df.copy()
    for col in df.select_dtypes(include=["object"]).columns:
        sample = df[col].dropna().head(5)
        if sample.empty:
            continue
        try:
            parsed = pd.to_datetime(sample, format="mixed")
            if parsed.notna().all():
                df[col] = pd.to_datetime(df[col], format="mixed")
        except (ValueError, TypeError):
            continue
    return df


def _json_value(value: Any) -> Any:
    """Convert values json.dumps rejects: PostgreSQL NUMERIC and list columns."""
    if isinstance(value, Decimal):
        return float(value) if value.is_finite() else None
    return value.tolist() if isinstance(value, np.ndarray) else value


def _series_to_json_list(series: pd.Series) -> list[Any]:
    # Starlette's JSONResponse uses allow_nan=False, so NaN/NaT/Inf would crash
    # serialization. Convert them to None here. Boolean-indexed assignment on
    # an object-dtype Series preserves None rather than coercing it back to NaN.
    if pd.api.types.is_datetime64_any_dtype(series):
        out = series.dt.strftime("%Y-%m-%dT%H:%M:%S").astype(object)
        out[series.isna()] = None
        return out.tolist()
    if pd.api.types.is_float_dtype(series):
        out = series.astype(object)
        out[series.isna()] = None
        out[~np.isfinite(series.fillna(np.nan).astype(float))] = None
        return out.tolist()
    out = series.astype(object)
    out[series.isna()] = None
    return [_json_value(value) for value in out.tolist()]


def _resolve_column_refs(val: Any, df: pd.DataFrame) -> Any:
    """Replace column names in ``val``, at any depth, with that column's values."""
    if isinstance(val, dict):
        if "literal" in val and len(val) == 1:
            return val["literal"]
        return {k: _resolve_column_refs(v, df) for k, v in val.items()}
    if isinstance(val, list):
        return [_resolve_column_refs(item, df) for item in val]
    if isinstance(val, str) and val in df.columns:
        return _series_to_json_list(df[val])
    return val


def _has_column_ref(val: Any, columns: set[str]) -> bool:
    if isinstance(val, dict):
        if "literal" in val and len(val) == 1:
            return False
        return any(_has_column_ref(v, columns) for v in val.values())
    if isinstance(val, list):
        return any(_has_column_ref(item, columns) for item in val)
    return isinstance(val, str) and val in columns


def split_traces_by_group(
    traces: list[dict[str, Any]], df: pd.DataFrame
) -> list[tuple[dict[str, Any], pd.DataFrame]]:
    """Auto-split traces when ``name`` references a DataFrame column.

    Returns ``(trace, rows)`` pairs, with column references left unresolved, so
    that every reference in a trace resolves against that trace's own rows.
    """
    columns = set(df.columns)
    expanded: list[tuple[dict[str, Any], pd.DataFrame]] = []

    for trace in traces:
        group_col = trace.get("name")
        refs = {k: v for k, v in trace.items() if k not in ("type", "mode", "name")}
        # A trace with no column refs would split into identical copies.
        if (
            not isinstance(group_col, str)
            or group_col not in columns
            or not _has_column_ref(refs, columns)
        ):
            expanded.append((trace, df))
            continue

        for group_value, sub_df in df.groupby(group_col, sort=True):
            expanded.append(({**trace, "name": str(group_value)}, sub_df))

    return expanded


def resolve_plotly_spec(spec: dict[str, Any], df: pd.DataFrame) -> dict[str, Any]:
    """Replace column name references in a Plotly spec with actual data arrays."""
    df = coerce_dates(df)

    resolved: dict[str, Any] = {"data": []}
    for trace, rows in split_traces_by_group(spec.get("data", []), df):
        resolved["data"].append(
            {
                key: val if key in ("type", "name") else _resolve_column_refs(val, rows)
                for key, val in trace.items()
            }
        )
    if "layout" in spec:
        resolved["layout"] = spec["layout"]
    return apply_consistent_category_colors(resolved)


# ---------------------------------------------------------------------------
# Map (deck.gl) specs
# ---------------------------------------------------------------------------

MAX_MAP_LAYERS = 5
MAX_MAP_ROWS_PER_LAYER = 200_000

# Layer type -> (required column keys, optional column keys). ``source`` and
# ``target`` each hold a [lon, lat] pair of columns; every other key holds one.
_MAP_LAYER_KEYS: dict[str, tuple[tuple[str, ...], tuple[str, ...]]] = {
    "scatter": (("lat", "lon"), ("radius", "color")),
    "line": (("source", "target"), ("color",)),
    "arc": (("source", "target"), ("color",)),
    "hexagon": (("lat", "lon"), ("weight",)),
    "geojson": (("geometry",), ("fill",)),
}


def _decode_json(value: Any) -> Any:
    """Decode a nested tool argument that a backend returned as a JSON string."""
    if not isinstance(value, str):
        return value
    try:
        return json.loads(value)
    except json.JSONDecodeError:
        return None


def normalize_map_input(input_data: dict[str, Any]) -> dict[str, Any]:
    """Put visualize_map input into the ``sql``/``title``/``plotly_spec`` shape of charts.

    Accepts the LLM's tool input (top-level ``view`` and ``layers``) or its own
    output, so a stored map can be re-run from a report or dashboard card. ``sql``
    is every layer's SQL joined for display; it is never executed.
    """
    spec = _decode_json(input_data.get("plotly_spec"))
    source = spec if isinstance(spec, dict) else input_data
    raw_layers = _decode_json(source.get("layers"))
    layers: list[Any] = []
    for layer in raw_layers if isinstance(raw_layers, list) else []:
        layer = _decode_json(layer)
        if isinstance(layer, dict):
            # Drop data, length, palette and domain from an already resolved layer.
            layer = {
                k: v for k, v in layer.items() if k not in ("data", "length", "palette", "domain")
            }
            layer["sql"] = str(layer.get("sql") or "").strip().rstrip(";")
        layers.append(layer)
    view = _decode_json(source.get("view"))
    return {
        "title": input_data.get("title") or "Map",
        "sql": ";\n\n".join(layer["sql"] for layer in layers if isinstance(layer, dict)),
        "plotly_spec": {
            "kind": "deck",
            "view": view if isinstance(view, dict) else None,
            "layers": layers,
        },
    }


def _map_layer_columns(layer: dict[str, Any], df: pd.DataFrame) -> list[str]:
    """Return the columns a map layer uses, or raise ValueError if it is malformed."""
    layer_type = layer.get("type")
    if layer_type not in _MAP_LAYER_KEYS:
        valid = ", ".join(_MAP_LAYER_KEYS)
        msg = f"Unknown layer type {layer_type!r}. Valid types: {valid}."
        raise ValueError(msg)
    required, optional = _MAP_LAYER_KEYS[layer_type]

    columns: list[Any] = []
    for key in (*required, *optional):
        value = layer.get(key)
        if value is None:
            if key in required:
                msg = f"A {layer_type} layer needs {key!r}."
                raise ValueError(msg)
        elif key in ("source", "target"):
            if not isinstance(value, list) or len(value) != 2:
                msg = f"{key!r} must be a [lon column, lat column] pair."
                raise ValueError(msg)
            columns.extend(value)
        else:
            columns.append(value)
    tooltip = layer.get("tooltip") or []
    if not isinstance(tooltip, list):
        msg = "'tooltip' must be a list of column names."
        raise ValueError(msg)
    columns.extend(tooltip)

    available = set(df.columns)
    missing = [str(c) for c in columns if not isinstance(c, str) or c not in available]
    if missing:
        msg = (
            f"Columns not in the query result: {', '.join(missing)}. "
            f"Available columns: {', '.join(map(str, df.columns))}."
        )
        raise ValueError(msg)
    return list(dict.fromkeys(columns))


def _map_column(series: pd.Series) -> pd.Series:
    """Convert Decimal columns (Postgres NUMERIC) to float so they count as numeric."""
    if series.dtype == object and any(isinstance(v, Decimal) for v in series):
        return pd.to_numeric(series, errors="coerce")
    return series


def _map_column_values(series: pd.Series) -> list[Any]:
    return [
        v if v is None or isinstance(v, (str, int, float, bool)) else str(v)
        for v in _series_to_json_list(series)
    ]


def resolve_map_layer(layer: dict[str, Any], df: pd.DataFrame) -> dict[str, Any]:
    """Attach a layer's raw columns and color scale to it.

    The column-to-accessor mapping happens in the browser (``renderDeckMap.ts``).
    Raises ValueError, with a message the LLM can act on, for a bad layer.
    """
    columns = _map_layer_columns(layer, df)
    if len(df) > MAX_MAP_ROWS_PER_LAYER:
        msg = (
            f"The query returned {len(df):,} rows; the limit is {MAX_MAP_ROWS_PER_LAYER:,} "
            "per layer. Aggregate in SQL, for example by rounding the coordinates."
        )
        raise ValueError(msg)

    data = {col: _map_column(df[col]) for col in columns}
    resolved = {
        **layer,
        "data": {col: _map_column_values(series) for col, series in data.items()},
        "length": len(df),
    }
    color_col = layer.get("fill") if layer["type"] == "geojson" else layer.get("color")
    if color_col is None:
        return resolved

    series = data[color_col]
    if pd.api.types.is_numeric_dtype(series) and not pd.api.types.is_bool_dtype(series):
        finite = [v for v in resolved["data"][color_col] if v is not None]
        if finite:
            resolved["domain"] = [min(finite), max(finite)]
    else:
        values = dict.fromkeys(v for v in resolved["data"][color_col] if v is not None)
        # Keys match JavaScript's String(value): booleans are lowercase.
        resolved["palette"] = {
            v if isinstance(v, str) else json.dumps(v): _stable_category_color(v) for v in values
        }
    return resolved


def _summarize_map_layer(number: int, layer: dict[str, Any]) -> str:
    """Describe a resolved layer for the LLM: row count and a summary per column."""
    parts = []
    for col, values in layer["data"].items():
        present = [v for v in values if v is not None]
        if present and all(isinstance(v, (int, float)) for v in present):
            summary = f"{min(present):g} to {max(present):g}"
        elif layer["type"] == "geojson" and col == layer["geometry"]:
            summary = "geometry"
        else:
            summary = f"{len(set(present))} distinct"
        nulls = len(values) - len(present)
        parts.append(f"{col} ({summary}{f', {nulls} null' if nulls else ''})")
    return f"Layer {number} ({layer['type']}): {layer['length']} rows; " + ", ".join(parts)


def sql_error_hint(error_msg: str, dialect: str = "duckdb") -> str:
    """Return a short hint to help the model fix common SQL errors."""
    hints: list[str] = []
    lower = error_msg.lower()
    if "not found in from clause" in lower or "referenced column" in lower:
        hints.append(
            "HINT: Column not found in FROM tables. Check the schema and add a JOIN if needed."
        )
    if "ambiguous" in lower:
        hints.append("HINT: Qualify the column with a table alias.")
    if "scalar function" in lower and "does not exist" in lower:
        match dialect:
            case "postgres":
                hints.append(
                    "HINT: PostgreSQL syntax — use DATE_TRUNC, EXTRACT, TO_CHAR, col::type."
                )
            case "sqlite":
                hints.append(
                    "HINT: SQLite syntax — use strftime(), date(), datetime(). "
                    "No DATE_TRUNC or EXTRACT."
                )
            case _:
                hints.append(
                    "HINT: DuckDB syntax — use DATE_TRUNC, EXTRACT, STRFTIME, col::DATE. "
                    "Not TO_DATE, DATE_FORMAT, TO_CHAR."
                )
    if "table with name" in lower and "does not exist" in lower:
        hints.append("HINT: Table not found. Check the schema for available tables.")
    if "syntax error" in lower:
        hints.append("HINT: Write a plain SQL SELECT query. No embedded data or XML tags.")
    return ("\n" + "\n".join(hints)) if hints else ""


def extract_suggestions(text: str) -> list[str]:
    """Extract follow-up suggestions from ``---`` separator + JSON array."""
    parts = re.split(r"\n---\s*\n", text, maxsplit=1)
    if len(parts) < 2:
        return []
    match = re.search(r"\[.*\]", parts[1], re.DOTALL)
    if not match:
        return []
    try:
        return json.loads(match.group())
    except (json.JSONDecodeError, TypeError):
        return []


def df_to_html_table(df: pd.DataFrame, max_rows: int = 200) -> str:
    """Render a DataFrame as a styled HTML table string."""
    if df.empty:
        return "<p class='empty-result'>Query returned no rows.</p>"

    display_df = df.head(max_rows)

    html = f"<div class='result-table-wrap' data-total-rows='{len(df)}'>"
    html += (
        "<div class='table-toolbar'>"
        "<input class='table-filter' placeholder='Filter rows...'>"
        "<button class='export-csv-btn'>Download CSV</button>"
        "</div>"
    )
    html += "<table class='result-table'><thead><tr>"
    for i, col in enumerate(display_df.columns):
        html += f"<th data-col='{i}'>{escape_html(str(col))}<span class='sort-arrow'></span></th>"
    html += "</tr></thead><tbody>"
    for _, row in display_df.iterrows():
        html += "<tr>"
        for col in display_df.columns:
            val = row[col]
            # pd.isna is elementwise on a list column's values
            if pd.api.types.is_scalar(val) and pd.isna(val):
                html += "<td class='null-val'>NULL</td>"
            else:
                html += f"<td>{escape_html(str(val))}</td>"
        html += "</tr>"
    html += "</tbody></table>"
    html += "<div class='table-pagination'></div>"
    html += "</div>"
    return html


# ---------------------------------------------------------------------------
# SQL execution with validation
# ---------------------------------------------------------------------------


@dataclass
class SqlExecutionResult:
    """Result of executing SQL with validation."""

    df: pd.DataFrame | None = None
    elapsed_ms: float = 0.0
    error: str | None = None
    validation_error: str | None = None
    validation_status: str = "not_run"
    validation_errors: list[str] = field(default_factory=list)
    truncated: bool = False
    truncation_reason: str | None = None


async def execute_sql_with_validation(
    sql: str,
    run_sql: RunSql,
    schema_map: dict[str, set[str]] | None = None,
    dialect: str = "duckdb",
    measure_rules: dict[tuple[str, str], MeasureAggregationRule] | None = None,
) -> SqlExecutionResult:
    """Execute SQL with optional schema validation.

    Parameters
    ----------
    sql:
        The SQL query to execute.
    run_sql:
        Async function that executes SQL and returns a DataFrame.
    schema_map:
        Optional mapping of table names to column names for validation.
    dialect:
        SQL dialect for validation and error hints.

    Returns
    -------
    SqlExecutionResult with the DataFrame or error information.
    """
    if not sql or not sql.strip():
        return SqlExecutionResult(
            elapsed_ms=0.0,
            error="SQL query is empty. Provide a non-empty SQL statement.",
            validation_status="not_run",
            validation_errors=[],
        )

    # Validate SQL against schema if available
    if schema_map:
        vr = validate_sql(
            sql,
            schema_map,
            dialect=dialect,
            measure_rules=measure_rules,
        )
        if not vr.valid:
            logger.warning(f"SQL validation failed: {vr.error_message}")
            return SqlExecutionResult(
                elapsed_ms=0.0,
                validation_error=vr.error_message,
                validation_status="failed",
                validation_errors=vr.errors,
            )
        validation_status = "passed"
        validation_errors: list[str] = []
    else:
        validation_status = "not_run"
        validation_errors = []

    # Execute the query
    t0 = time.perf_counter()
    try:
        df = await run_sql(sql)
        elapsed_ms = (time.perf_counter() - t0) * 1000
        # Runners signal client-side truncation (e.g. Spark's byte cap) via
        # df.attrs. Lift it out now: df.attrs is ephemeral and doesn't
        # survive downstream pandas operations.
        truncated = bool(df.attrs.get("truncated")) if df is not None else False
        truncation_reason = (
            str(df.attrs.get("truncation_reason") or "") if df is not None else ""
        ) or None
        return SqlExecutionResult(
            df=df,
            elapsed_ms=elapsed_ms,
            validation_status=validation_status,
            validation_errors=validation_errors,
            truncated=truncated,
            truncation_reason=truncation_reason,
        )
    except QueryTimeoutError as e:
        elapsed_ms = (time.perf_counter() - t0) * 1000
        logger.warning(f"Query timed out after {elapsed_ms:.0f}ms: {sql[:200]}")
        return SqlExecutionResult(
            elapsed_ms=elapsed_ms,
            error=str(e),
            validation_status=validation_status,
            validation_errors=validation_errors,
        )
    except QueryError as e:
        elapsed_ms = (time.perf_counter() - t0) * 1000
        return SqlExecutionResult(
            elapsed_ms=elapsed_ms,
            error=str(e),
            validation_status=validation_status,
            validation_errors=validation_errors,
        )
    except Exception as e:
        elapsed_ms = (time.perf_counter() - t0) * 1000
        logger.exception("Unexpected SQL error")
        return SqlExecutionResult(
            elapsed_ms=elapsed_ms,
            error=str(e),
            validation_status=validation_status,
            validation_errors=validation_errors,
        )


# ---------------------------------------------------------------------------
# Tool execution result
# ---------------------------------------------------------------------------


@dataclass
class ToolResult:
    """Result of executing a tool call."""

    result_text: str  # Text sent back to the LLM
    result_html: str | None = None  # HTML for UI display (table or chart)
    meta: dict[str, Any] = field(default_factory=dict)  # Timing / row info
    df: pd.DataFrame | None = None  # Raw dataframe for CLI output
    # Resolved chart spec. Despite the name this is a Plotly spec *or* a map spec
    # (``{"kind": "deck", ...}``, see ``is_deck_spec``): maps share the chart storage
    # path, and every stored session, report and dashboard already uses this key.
    plotly_spec: dict[str, Any] | None = None


def _format_sql(sql: str, dialect: str = "duckdb") -> str | None:
    """Pretty-print SQL using sqlglot. Returns None if formatting fails."""
    try:
        import sqlglot

        formatted = sqlglot.transpile(sql, read=dialect, write=dialect, pretty=True)
        return formatted[0] if formatted else None
    except Exception:
        return None


def _build_tool_meta(
    tool: str,
    sql: str,
    execution_result: SqlExecutionResult,
    dialect: str = "duckdb",
    turn_id: str = "",
) -> dict[str, Any]:
    """Build metadata dict for tool result."""
    from datetime import datetime, timezone

    meta: dict[str, Any] = {
        "tool": tool,
        "sql": sql,
        "formatted_sql": _format_sql(sql, dialect) or sql,
        "execution_time_ms": round(execution_result.elapsed_ms, 1),
        "row_count": None,
        "column_count": None,
        "error": execution_result.error or execution_result.validation_error,
        "validation": {
            "status": execution_result.validation_status,
            "errors": execution_result.validation_errors,
        },
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }
    if turn_id:
        meta["turn_id"] = turn_id
    if execution_result.df is not None:
        meta["row_count"] = len(execution_result.df)
        meta["column_count"] = len(execution_result.df.columns)
        meta["columns"] = list(execution_result.df.columns)
    if execution_result.truncated:
        meta["truncated"] = True
        meta["truncation_reason"] = execution_result.truncation_reason
    return meta


async def _log_query(
    query_logger: QueryLogger | None,
    session_id: str,
    user_question: str,
    tool: str,
    sql: str,
    execution_result: SqlExecutionResult,
    turn_id: str = "",
) -> None:
    """Log a query execution if logger is available.

    Off the event loop: the log is a SQLite write that can wait on a lock.
    """
    if not query_logger:
        return
    await asyncio.to_thread(
        query_logger.log,
        session_id=session_id,
        user_question=user_question,
        tool=tool,
        sql=sql,
        execution_time_ms=execution_result.elapsed_ms,
        row_count=len(execution_result.df) if execution_result.df is not None else None,
        column_count=len(execution_result.df.columns) if execution_result.df is not None else None,
        error=execution_result.error or execution_result.validation_error,
        turn_id=turn_id or None,
    )


# About 2,000 tokens: enough for most aggregated results in full.
RESULT_PREVIEW_CHARS = 8000


def csv_preview(df: pd.DataFrame, limit: int = RESULT_PREVIEW_CHARS) -> str:
    """``df`` as CSV for the model to read.

    The whole result when it fits in ``limit`` characters. Otherwise whole
    rows from the start and the end (rankings put the answer first, time
    series put the latest values last), with a line saying how many rows
    in between were left out.
    """
    csv = df.to_csv(index=False)
    if len(csv) <= limit:
        return csv
    # Estimate how many rows fit, then shrink until the preview does.
    rows = max(2, int(len(df) * limit / len(csv)))
    while rows > 1:
        head, tail = df.head(rows - rows // 2), df.tail(rows // 2)
        omitted = len(df) - len(head) - len(tail)
        text = (
            head.to_csv(index=False)
            + f"... {omitted} rows omitted ...\n"
            + tail.to_csv(index=False, header=False)
        )
        if len(text) <= limit:
            return text
        rows = rows * 3 // 4 if rows > 4 else rows - 1
    # Even one row is too wide: cut it.
    return csv[:limit] + f"\n... (cut at {limit} characters of {len(df)} rows)"


async def _execute_run_sql(
    input_data: dict[str, Any],
    run_sql: RunSql,
    schema_map: dict[str, set[str]] | None,
    dialect: str,
    measure_rules: dict[tuple[str, str], MeasureAggregationRule] | None,
    query_logger: QueryLogger | None,
    session_id: str,
    user_question: str,
    turn_id: str = "",
) -> ToolResult:
    """Execute the run_sql tool."""
    sql = input_data.get("sql", "")

    result = await execute_sql_with_validation(
        sql,
        run_sql,
        schema_map,
        dialect,
        measure_rules=measure_rules,
    )
    await _log_query(
        query_logger, session_id, user_question, "run_sql", sql, result, turn_id=turn_id
    )
    meta = _build_tool_meta("run_sql", sql, result, dialect=dialect, turn_id=turn_id)

    # Handle validation error
    if result.validation_error:
        return ToolResult(
            result_text=f"SQL validation error: {result.validation_error}\n"
            "HINT: Check the schema and fix the table/column names.",
            meta=meta,
        )

    # Handle execution error
    if result.error:
        hint = sql_error_hint(result.error, dialect=dialect)
        return ToolResult(
            result_text=f"SQL error: {result.error}{hint}",
            result_html=f"<p class='sql-error'>SQL error: {escape_html(result.error)}</p>",
            meta=meta,
        )

    # Handle empty result
    df = result.df
    if df is None or df.empty:
        if result.truncated:
            reason = result.truncation_reason or "Result truncated before any rows returned."
            return ToolResult(
                result_text=(
                    "Query was truncated before any rows could be returned. "
                    f"{reason} The database likely holds matching data — "
                    "add aggregation or a tighter LIMIT to get a usable answer."
                ),
                result_html=(
                    f"<p class='sql-warning'>Result truncated: {escape_html(reason)}</p>"
                ),
                meta=meta,
                df=df,
            )
        return ToolResult(
            result_text="Query executed successfully. No rows returned.",
            meta=meta,
            df=df,
        )

    # Build success response
    result_text = f"{csv_preview(df)}\n\nReturned {len(df)} rows, {len(df.columns)} columns."
    if result.truncated:
        reason = result.truncation_reason or "Result truncated by client-side cap."
        result_text += f"\n\n⚠ Partial result — {reason}"
    result_html = df_to_html_table(df)
    if result.truncated:
        reason = result.truncation_reason or "Result truncated by client-side cap."
        result_html = (
            f"<p class='sql-warning'>Partial result — {escape_html(reason)}</p>" + result_html
        )

    return ToolResult(
        result_text=result_text,
        result_html=result_html,
        meta=meta,
        df=df,
    )


async def _execute_visualize_data(
    input_data: dict[str, Any],
    run_sql: RunSql,
    schema_map: dict[str, set[str]] | None,
    dialect: str,
    measure_rules: dict[tuple[str, str], MeasureAggregationRule] | None,
    query_logger: QueryLogger | None,
    session_id: str,
    user_question: str,
    turn_id: str = "",
) -> ToolResult:
    """Execute the visualize_data tool."""
    sql = input_data.get("sql", "")
    title = input_data.get("title", "Chart")
    plotly_spec = input_data.get("plotly_spec", {})
    # Some OpenAI-compat backends (notably Ollama) hand the nested
    # plotly_spec object back as a JSON-encoded string inside the tool
    # arguments, even though the schema declares it as type=object.
    # Decode defensively so resolve_plotly_spec's dict contract holds
    # instead of raising AttributeError on `.get`.
    if isinstance(plotly_spec, str):
        try:
            plotly_spec = json.loads(plotly_spec)
        except json.JSONDecodeError:
            plotly_spec = {}

    result = await execute_sql_with_validation(
        sql,
        run_sql,
        schema_map,
        dialect,
        measure_rules=measure_rules,
    )
    await _log_query(
        query_logger,
        session_id,
        user_question,
        "visualize_data",
        sql,
        result,
        turn_id=turn_id,
    )
    meta = _build_tool_meta("visualize_data", sql, result, dialect=dialect, turn_id=turn_id)

    # Handle validation error
    if result.validation_error:
        return ToolResult(
            result_text=f"SQL validation error: {result.validation_error}\n"
            "HINT: Check the schema and fix the table/column names.",
            meta=meta,
        )

    # Handle execution error
    if result.error:
        hint = sql_error_hint(result.error, dialect=dialect)
        return ToolResult(
            result_text=f"Visualization error: {result.error}{hint}",
            result_html=f"<p class='sql-error'>Visualization error: {escape_html(result.error)}</p>",
            meta=meta,
        )

    # Handle empty result
    df = result.df
    if df is None or df.empty:
        return ToolResult(
            result_text="Query returned no rows — nothing to visualize.",
            meta=meta,
            df=df,
        )

    # Build chart
    try:
        resolved = resolve_plotly_spec(plotly_spec, df)
        layout = resolved.get("layout", {})
        if "title" not in layout:
            layout["title"] = title
            resolved["layout"] = layout
        chart_html = build_chart_html(resolved, title)
        # Include the data so the answer can quote the numbers in the chart.
        result_text = (
            f"Created chart: {title} ({len(df)} rows, {len(df.columns)} columns).\n\n"
            f"{csv_preview(df)}"
        )

        return ToolResult(
            result_text=result_text,
            result_html=chart_html,
            meta=meta,
            df=df,
            plotly_spec=resolved,
        )
    except Exception as e:
        logger.exception("Chart building error")
        return ToolResult(
            result_text=f"Chart building error: {e}",
            result_html=f"<p class='sql-error'>Chart error: {escape_html(str(e))}</p>",
            meta=meta,
            df=df,
        )


async def _execute_visualize_map(  # noqa: C901
    input_data: dict[str, Any],
    run_sql: RunSql,
    schema_map: dict[str, set[str]] | None,
    dialect: str,
    measure_rules: dict[tuple[str, str], MeasureAggregationRule] | None,
    query_logger: QueryLogger | None,
    session_id: str,
    user_question: str,
    turn_id: str = "",
) -> ToolResult:
    """Execute the visualize_map tool."""
    normalized = normalize_map_input(input_data)
    title = normalized["title"]
    spec = normalized["plotly_spec"]
    layers = spec["layers"]

    # Outcome of the layers run so far, combined for the tool metadata.
    combined = SqlExecutionResult()
    frames: list[pd.DataFrame] = []

    def build_meta(error: str | None = None) -> dict[str, Any]:
        if error and not combined.error and not combined.validation_error:
            combined.error = error
        meta = _build_tool_meta(
            "visualize_map", normalized["sql"], combined, dialect=dialect, turn_id=turn_id
        )
        layer_sql = [
            _format_sql(layer["sql"], dialect) or layer["sql"]
            for layer in layers
            if isinstance(layer, dict) and layer["sql"]
        ]
        meta["layer_sql"] = layer_sql
        meta["formatted_sql"] = ";\n\n".join(layer_sql)
        if frames:
            meta["row_count"] = sum(len(df) for df in frames)
            # Dashboard filters apply to every layer, so offer only shared columns.
            meta["columns"] = [
                col for col in frames[0].columns if all(col in df.columns for df in frames)
            ]
            meta["column_count"] = len(meta["columns"])
        return meta

    def failure(text: str) -> ToolResult:
        return ToolResult(
            result_text=f"Map error: {text}",
            result_html=f"<p class='sql-error'>Map error: {escape_html(text)}</p>",
            meta=build_meta(error=text),
        )

    # Checked before any SQL runs. The web app relies on this: it asks the user to
    # confirm each layer's SQL only for maps that pass the layer limit.
    if not layers:
        return failure("'layers' must be a non-empty list.")
    if len(layers) > MAX_MAP_LAYERS:
        return failure(f"A map can have at most {MAX_MAP_LAYERS} layers; got {len(layers)}.")
    if not all(isinstance(layer, dict) for layer in layers):
        return failure("Each entry in 'layers' must be an object.")

    resolved_layers: list[dict[str, Any]] = []
    for number, layer in enumerate(layers, start=1):
        result = await execute_sql_with_validation(
            layer["sql"], run_sql, schema_map, dialect, measure_rules=measure_rules
        )
        await _log_query(
            query_logger,
            session_id,
            user_question,
            "visualize_map",
            layer["sql"],
            result,
            turn_id=turn_id,
        )
        combined.elapsed_ms += result.elapsed_ms
        combined.error = result.error
        combined.validation_error = result.validation_error
        combined.validation_status = result.validation_status
        combined.validation_errors = result.validation_errors
        if result.truncated:
            combined.truncated = True
            combined.truncation_reason = result.truncation_reason

        if result.validation_error:
            return ToolResult(
                result_text=f"Layer {number}: SQL validation error: {result.validation_error}\n"
                "HINT: Check the schema and fix the table/column names.",
                meta=build_meta(),
            )
        if result.error or result.df is None:
            error = result.error or "The query returned no result."
            return failure(f"Layer {number}: {error}{sql_error_hint(error, dialect=dialect)}")
        frames.append(result.df)
        try:
            resolved_layers.append(resolve_map_layer(layer, result.df))
        except ValueError as e:
            return failure(f"Layer {number}: {e}")

    df = frames[0] if len(frames) == 1 else None
    if all(frame.empty for frame in frames):
        return ToolResult(
            result_text="Query returned no rows — nothing to map.", meta=build_meta(), df=df
        )

    summaries = [_summarize_map_layer(i, layer) for i, layer in enumerate(resolved_layers, 1)]
    result_text = "\n".join([f"Created map: {title}.", *summaries])
    if combined.truncated:
        reason = combined.truncation_reason or "Result truncated by client-side cap."
        result_text += f"\n\n⚠ Partial result — {reason}"
    return ToolResult(
        result_text=result_text,
        meta=build_meta(),
        df=df,
        plotly_spec={**spec, "title": title, "layers": resolved_layers},
    )


async def execute_tool(
    name: str,
    input_data: dict[str, Any],
    *,
    run_sql: RunSql,
    schema_map: dict[str, set[str]] | None = None,
    dialect: str = "duckdb",
    measure_rules: dict[tuple[str, str], MeasureAggregationRule] | None = None,
    query_logger: QueryLogger | None = None,
    session_id: str = "",
    user_question: str = "",
    turn_id: str = "",
) -> ToolResult:
    """Execute a tool call and return structured results.

    Parameters
    ----------
    name:
        Tool name ("run_sql", "visualize_data" or "visualize_map").
    input_data:
        Tool input parameters.
    run_sql:
        Async function that executes SQL and returns a DataFrame.
    schema_map:
        Optional mapping of table names to column names for validation.
    dialect:
        SQL dialect for validation and error hints.
    query_logger:
        Optional query logger instance.
    session_id:
        Session ID for logging.
    user_question:
        User question for logging context.

    Returns
    -------
    ToolResult with execution results and metadata.
    """
    match name:
        case "run_sql":
            return await _execute_run_sql(
                input_data,
                run_sql,
                schema_map,
                dialect,
                measure_rules,
                query_logger,
                session_id,
                user_question,
                turn_id,
            )
        case "visualize_data":
            return await _execute_visualize_data(
                input_data,
                run_sql,
                schema_map,
                dialect,
                measure_rules,
                query_logger,
                session_id,
                user_question,
                turn_id,
            )
        case "visualize_map":
            return await _execute_visualize_map(
                input_data,
                run_sql,
                schema_map,
                dialect,
                measure_rules,
                query_logger,
                session_id,
                user_question,
                turn_id,
            )
        case _:
            return ToolResult(result_text=f"Unknown tool: {name}", meta={})


# ---------------------------------------------------------------------------
# Agent loop
# ---------------------------------------------------------------------------


@dataclass
class TextDelta:
    """A piece of the model's text, streamed as it is written."""

    text: str


@dataclass
class ToolCalls:
    """The model asked for tools.

    The consumer runs ``calls`` and appends one result string per call to
    ``results`` before asking for the next event. Setting ``cancelled`` ends
    the turn after those results are recorded, which keeps the history valid:
    every tool call must be followed by its result.
    """

    text: str  # Text the model wrote before the calls (already streamed)
    calls: list[ToolUseBlock]
    results: list[str] = field(default_factory=list)
    cancelled: bool = False
    # Usage so far in the turn (updated in place), for a turn that ends early.
    usage: Usage = field(default_factory=Usage)
    api_calls: int = 0


@dataclass
class TurnEnd:
    """The turn is over. Always the last event unless the turn was cancelled."""

    # Text to show for the final response, without the suggestions section.
    # Everything in it has already been streamed as ``TextDelta``s.
    text: str
    # Text to show after ``text`` that was not streamed: why the turn stopped
    # early. ``None`` when the model finished normally.
    notice: str | None = None
    suggestions: list[str] = field(default_factory=list)
    reason: str = "end_turn"  # end_turn, max_tokens, refusal, budget, max_iterations
    usage: Usage = field(default_factory=Usage)
    api_calls: int = 0


AgentEvent = TextDelta | ToolCalls | TurnEnd

DEFAULT_MAX_TOKENS: int = DEFAULT_MAX_OUTPUT_TOKENS

# Start of the suggestions section (``\n---\n`` + JSON array). Streamed text is
# held back from this marker on, so suggestions never flash up in the answer.
_SUGGESTIONS_MARKER = "\n---"


def strip_suggestions(text: str) -> tuple[str, list[str]]:
    """Split a final response into display text and follow-up suggestions."""
    suggestions = extract_suggestions(text)
    if suggestions:
        text = re.split(r"\n---\s*\n", text, maxsplit=1)[0].rstrip()
    return text, suggestions


async def run_agent_turn(  # noqa: C901
    *,
    llm_client: LLMClient,
    model: str,
    system_prompt: str,
    messages: list[dict[str, Any]],
    tools: list[dict[str, Any]],
    max_tokens: int = DEFAULT_MAX_TOKENS,
    max_iterations: int = 15,
    max_cost_usd: float | None = None,
    provider: str = "anthropic",
    trim: Callable[[list[dict[str, Any]]], list[dict[str, Any]]] | None = None,
) -> AsyncGenerator[AgentEvent, None]:
    """Run one user turn of the agent loop, yielding events as they happen.

    The caller appends the user's message to ``messages`` first. This
    function appends every model response and tool-result message to
    ``messages`` exactly as sent, so the history stays append-only: current
    Claude models reject thinking blocks whose earlier context was edited.

    ``trim`` maps the full history to the part sent to the model.
    ``max_cost_usd`` stops the turn before running more tools once the
    estimated cost passes it (only for providers in ``cost.MODEL_PRICING``).
    """
    totals = Usage()
    api_calls = 0

    def end(text: str, **kwargs: Any) -> TurnEnd:
        return TurnEnd(text=text, usage=totals, api_calls=api_calls, **kwargs)

    for _ in range(max_iterations):
        # Stream text, holding back from the suggestions marker on.
        streamed = ""
        buffer = ""
        response = None
        # aclosing: if the consumer stops mid-stream, release the provider's
        # HTTP stream now rather than at garbage collection.
        async with aclosing(
            llm_client.stream_message(
                model=model,
                system=system_prompt,
                messages=trim(messages) if trim else messages,
                tools=tools,
                max_tokens=max_tokens,
            )
        ) as stream:
            async for item in stream:
                if isinstance(item, LLMResponse):
                    response = item
                    continue
                buffer += item
                marker = buffer.find(_SUGGESTIONS_MARKER)
                # Without the marker, hold back a tail that could be its start.
                limit = marker if marker >= 0 else max(len(buffer) - len(_SUGGESTIONS_MARKER), 0)
                if limit > len(streamed):
                    yield TextDelta(buffer[len(streamed) : limit])
                    streamed = buffer[:limit]
        if response is None:
            msg = "LLM stream ended without a response"
            raise LLMResponseError(msg)

        api_calls += 1
        for name in (
            "input_tokens",
            "output_tokens",
            "cache_creation_input_tokens",
            "cache_read_input_tokens",
            "elapsed_seconds",
        ):
            setattr(totals, name, getattr(totals, name) + getattr(response.usage, name))
        logger.info(
            f"[tokens] call={api_calls} "
            f"input={response.usage.input_tokens} output={response.usage.output_tokens} "
            f"cache_create={response.usage.cache_creation_input_tokens} "
            f"cache_read={response.usage.cache_read_input_tokens}"
        )

        text = "".join(b.text for b in response.content if isinstance(b, TextBlock))
        display, suggestions = (
            strip_suggestions(text) if response.stop_reason == "end_turn" else (text, [])
        )
        if display.startswith(streamed) and len(display) > len(streamed):
            yield TextDelta(display[len(streamed) :])
            streamed = display
        content = serialize_content(response.content)

        if response.stop_reason == "tool_use":
            if max_cost_usd is not None:
                running_cost = build_cost_data(
                    model,
                    api_calls,
                    totals.input_tokens,
                    totals.output_tokens,
                    cache_creation_input_tokens=totals.cache_creation_input_tokens,
                    cache_read_input_tokens=totals.cache_read_input_tokens,
                    provider=provider,
                )["estimated_cost"]
                if running_cost is not None and running_cost > max_cost_usd:
                    logger.warning(
                        f"Agent cost budget exceeded: ${running_cost:.4f} > "
                        f"${max_cost_usd:.2f} (api_calls={api_calls})"
                    )
                    # The tool calls are not recorded: they will never get results.
                    yield end(
                        streamed,
                        notice=(
                            f"Stopped: estimated cost ${running_cost:.2f} exceeded the "
                            f"${max_cost_usd:.2f} budget for this question. Try a more "
                            "specific question or raise the budget."
                        ),
                        reason="budget",
                    )
                    return

            messages.append({"role": "assistant", "content": content})
            calls = ToolCalls(
                text=text,
                calls=[b for b in response.content if isinstance(b, ToolUseBlock)],
                usage=totals,
                api_calls=api_calls,
            )
            try:
                yield calls
            finally:
                # Record results even if the consumer stopped or raised, so
                # the history never ends in tool calls without results.
                results = calls.results + ["Tool was not run."] * (
                    len(calls.calls) - len(calls.results)
                )
                messages.append(
                    {
                        "role": "user",
                        "content": [
                            {"type": "tool_result", "tool_use_id": call.id, "content": result}
                            for call, result in zip(calls.calls, results, strict=False)
                        ],
                    }
                )
            if calls.cancelled:
                return
            continue

        if response.stop_reason in ("max_tokens", "refusal"):
            if response.stop_reason == "max_tokens":
                logger.warning(
                    f"LLM response truncated at max_tokens={max_tokens} "
                    f"(model={model}, api_calls={api_calls})"
                )
                notice = (
                    f"Response truncated: model hit the {max_tokens}-token output limit. "
                    "Try a narrower question or raise MAX_OUTPUT_TOKENS."
                )
                shown = f"_{notice}_"
            else:
                notice = shown = "The model declined to answer this request."
            # Drop half-written tool calls (they would need results) and
            # reasoning, which OpenAI rejects without the item that followed.
            kept = [
                b
                for b in content
                if b.get("type") != "tool_use" and b.get("type") not in REASONING_BLOCK_TYPES
            ]
            messages.append(
                {"role": "assistant", "content": [*kept, {"type": "text", "text": notice}]}
            )
            yield end(streamed, notice=shown, reason=response.stop_reason)
            return

        messages.append({"role": "assistant", "content": content})
        yield end(display, suggestions=suggestions)
        return

    yield end(
        "",
        notice="Reached maximum number of tool calls. Please try a simpler question.",
        reason="max_iterations",
    )


@dataclass
class AgentResult:
    """Final result of running the agent loop."""

    text: str  # Final assistant response text
    suggestions: list[str] = field(default_factory=list)
    tool_results: list[ToolResult] = field(default_factory=list)
    total_input_tokens: int = 0
    total_output_tokens: int = 0
    total_cache_creation_input_tokens: int = 0
    total_cache_read_input_tokens: int = 0
    total_elapsed_seconds: float = 0.0
    api_calls: int = 0
    truncated: bool = False


async def run_agent_loop(
    *,
    question: str,
    llm_client: LLMClient,
    model: str,
    system_prompt: str,
    run_sql: RunSql,
    schema_map: dict[str, set[str]] | None = None,
    dialect: str = "duckdb",
    measure_rules: dict[tuple[str, str], MeasureAggregationRule] | None = None,
    query_logger: QueryLogger | None = None,
    session_id: str = "",
    turn_id: str = "",
    messages: list[dict[str, Any]] | None = None,
    tools: list[dict[str, Any]] | None = None,
    max_iterations: int = 15,
    max_cost_usd: float | None = 1.0,
    provider: str = "anthropic",
    max_tokens: int = DEFAULT_MAX_TOKENS,
) -> AgentResult:
    """Answer ``question`` to completion, for CLI / headless use.

    Runs :func:`run_agent_turn` and executes each tool call with
    :func:`execute_tool`. ``messages`` is an optional existing history, which
    this appends to; ``tools`` defaults to ``WEB_TOOLS``.
    """
    if messages is None:
        messages = []
    messages.append({"role": "user", "content": question})

    collected: list[ToolResult] = []
    # aclosing: if a tool raises, the turn still records results for the
    # pending tool calls before the error propagates.
    async with aclosing(
        run_agent_turn(
            llm_client=llm_client,
            model=model,
            system_prompt=system_prompt,
            messages=messages,
            tools=WEB_TOOLS if tools is None else tools,
            max_tokens=max_tokens,
            max_iterations=max_iterations,
            max_cost_usd=max_cost_usd,
            provider=provider,
        )
    ) as turn:
        async for event in turn:
            if isinstance(event, ToolCalls):
                for call in event.calls:
                    result = await execute_tool(
                        call.name,
                        dict(call.input),
                        run_sql=run_sql,
                        schema_map=schema_map,
                        dialect=dialect,
                        measure_rules=measure_rules,
                        query_logger=query_logger,
                        session_id=session_id,
                        user_question=question,
                        turn_id=turn_id,
                    )
                    collected.append(result)
                    event.results.append(result.result_text)
            elif isinstance(event, TurnEnd):
                text = event.text
                if event.notice:
                    text = f"{text}\n\n{event.notice}" if text else event.notice
                return AgentResult(
                    text=text,
                    suggestions=event.suggestions,
                    tool_results=collected,
                    total_input_tokens=event.usage.input_tokens,
                    total_output_tokens=event.usage.output_tokens,
                    total_cache_creation_input_tokens=event.usage.cache_creation_input_tokens,
                    total_cache_read_input_tokens=event.usage.cache_read_input_tokens,
                    total_elapsed_seconds=event.usage.elapsed_seconds,
                    api_calls=event.api_calls,
                    truncated=event.reason == "max_tokens",
                )
    msg = "Agent turn ended without a result"
    raise RuntimeError(msg)
