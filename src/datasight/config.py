"""
Configuration helpers for datasight.

Loads schema descriptions, example queries, and creates SQL runners
from environment settings.
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from pathlib import Path
from functools import lru_cache
from typing import Any

import duckdb
import yaml
from loguru import logger

from datasight.exceptions import ConfigurationError
from datasight.runner import (
    DEFAULT_SPARK_MAX_RESULT_BYTES,
    CachingSqlRunner,
    DuckDBRunner,
    FlightSqlRunner,
    PostgresRunner,
    SparkConnectRunner,
    SQLiteRunner,
    SqlRunner,
    connect_duckdb_s3,
    is_s3_path,
)
from datasight.settings import DatabaseSettings


def normalize_db_mode(db_mode: str) -> str:
    """Normalize db_mode, accepting 'local' as an alias for 'duckdb'."""
    return "duckdb" if db_mode == "local" else db_mode


def set_env_vars(env_path: Path | str, updates: dict[str, str]) -> None:
    """Create-or-update an ``.env`` file, setting the given ``KEY=value`` pairs.

    Existing lines that match a key (commented or uncommented) are replaced
    in place. Keys not already present are appended. When ``env_path`` does
    not exist, a new file is created from the bundled env template so the
    user's LLM/API placeholders are preserved.
    """
    import re

    env_path = Path(env_path)
    if env_path.exists():
        text = env_path.read_text(encoding="utf-8")
    else:
        template_path = Path(__file__).parent / "templates" / "env.template"
        text = template_path.read_text(encoding="utf-8") if template_path.exists() else ""

    lines = text.splitlines()
    remaining = dict(updates)
    pattern = re.compile(r"^\s*#?\s*([A-Z_][A-Z0-9_]*)\s*=")
    out: list[str] = []
    for line in lines:
        match = pattern.match(line)
        key = match.group(1) if match else None
        if key and key in remaining:
            out.append(f"{key}={remaining.pop(key)}")
        else:
            out.append(line)
    if remaining:
        if out and out[-1].strip():
            out.append("")
        for key, value in remaining.items():
            out.append(f"{key}={value}")

    env_path.parent.mkdir(parents=True, exist_ok=True)
    env_path.write_text("\n".join(out) + "\n", encoding="utf-8")


def create_sql_runner(
    db_mode: str,
    db_path: str = "",
    flight_uri: str = "grpc://localhost:31337",
    flight_token: str | None = None,
    flight_username: str | None = None,
    flight_password: str | None = None,
    postgres_host: str = "localhost",
    postgres_port: int = 5432,
    postgres_database: str = "",
    postgres_user: str = "",
    postgres_password: str = "",
    postgres_url: str = "",
    postgres_sslmode: str = "prefer",
    spark_remote: str = "sc://localhost:15002",
    spark_token: str | None = None,
    spark_max_result_bytes: int = DEFAULT_SPARK_MAX_RESULT_BYTES,
    env: Mapping[str, str] | None = None,
) -> SqlRunner:
    """Create the appropriate SqlRunner based on db_mode.

    Parameters
    ----------
    db_mode:
        Database mode: "duckdb", "sqlite", "postgres", "flightsql", or "spark".
    db_path:
        Path to database file (for duckdb and sqlite modes).
    flight_*:
        Flight SQL connection parameters.
    postgres_*:
        PostgreSQL connection parameters.
    spark_*:
        Spark Connect parameters. ``spark_max_result_bytes`` caps how much
        Arrow data is materialized client-side before truncation.
    env:
        Environment for ``s3://`` DuckDB paths (AWS credentials,
        ``DUCKDB_EXTENSION_DIRECTORY``); default ``os.environ``.

    Returns
    -------
    A SqlRunner instance for the specified database.

    Raises
    ------
    ConfigurationError:
        If the database mode is invalid or required parameters are missing.
    """
    db_mode = normalize_db_mode(db_mode)

    match db_mode:
        case "flightsql":
            logger.info(f"Connecting to Flight SQL server: {flight_uri}")
            return FlightSqlRunner(
                uri=flight_uri,
                token=flight_token,
                username=flight_username,
                password=flight_password,
            )
        case "postgres":
            logger.info("Connecting to PostgreSQL")
            return PostgresRunner(
                host=postgres_host,
                port=postgres_port,
                dbname=postgres_database,
                user=postgres_user,
                password=postgres_password,
                url=postgres_url,
                sslmode=postgres_sslmode,
            )
        case "sqlite":
            if not db_path:
                msg = "DB_PATH is required for SQLite mode"
                raise ConfigurationError(msg)
            logger.info(f"Opening SQLite: {db_path}")
            return SQLiteRunner(database_path=db_path)
        case "duckdb":
            if not db_path:
                msg = "DB_PATH is required for DuckDB mode"
                raise ConfigurationError(msg)
            logger.info(f"Opening local DuckDB: {db_path}")
            return DuckDBRunner(database_path=db_path, env=env)
        case "spark":
            logger.info(f"Connecting to Spark Connect: {spark_remote}")
            return SparkConnectRunner(
                remote=spark_remote,
                token=spark_token,
                max_result_bytes=spark_max_result_bytes,
            )
        case _:
            msg = f"Invalid database mode: {db_mode}"
            raise ConfigurationError(msg)


def join_project_path(project_dir: str, name: str) -> str:
    """Resolve ``name`` against ``project_dir``, which may be an ``s3://`` URI."""
    if is_s3_path(name) or os.path.isabs(name):
        return name
    if is_s3_path(project_dir):
        return f"{project_dir.rstrip('/')}/{name}"
    return str(Path(project_dir) / name)


@lru_cache(maxsize=1)
def _s3_reader() -> duckdb.DuckDBPyConnection:
    return connect_duckdb_s3()


def read_project_text(path: str) -> str | None:
    """Read a project file, local or ``s3://``. Return None if it does not exist."""
    if not is_s3_path(path):
        if not os.path.exists(path):
            return None
        return Path(path).read_text(encoding="utf-8")
    try:
        row = _s3_reader().execute("SELECT content FROM read_text(?)", [path]).fetchone()
    except duckdb.IOException as e:
        # Missing objects surface as 404 ("No files found" for globs). Without
        # s3:ListBucket, S3 reports them as 403 and they raise here instead.
        if "404" in str(e) or "No files found" in str(e):
            return None
        raise
    return row[0] if row else None


def _load_config_text(
    path: str | None, project_dir: str, default_name: str, label: str
) -> tuple[str | None, str]:
    """Return ``(text, path)`` for an explicit config file or the project default.

    A missing default file is silent; a missing explicit file logs a warning.
    """
    if not path:
        default = join_project_path(project_dir, default_name)
        return read_project_text(default), default
    text = read_project_text(path)
    if text is None:
        logger.warning(f"{label} not found: {path}")
    return text, path


def create_sql_runner_from_settings(
    settings: DatabaseSettings,
    project_dir: str = "",
    *,
    sql_cache_max_bytes: int = 1 << 30,
    env: Mapping[str, str] | None = None,
) -> SqlRunner:
    """Create a SqlRunner from DatabaseSettings.

    Parameters
    ----------
    settings:
        Database settings.
    project_dir:
        Optional project directory for resolving relative paths.

    Returns
    -------
    A SqlRunner instance.
    """
    db_path = settings.path
    if settings.mode in ("duckdb", "sqlite") and db_path and project_dir:
        db_path = join_project_path(project_dir, db_path)

    logger.info(f"Database mode: {settings.mode} (dialect: {settings.sql_dialect})")

    runner = create_sql_runner(
        db_mode=settings.mode,
        db_path=db_path,
        flight_uri=settings.flight_uri,
        flight_token=settings.flight_token,
        flight_username=settings.flight_username,
        flight_password=settings.flight_password,
        postgres_host=settings.postgres_host,
        postgres_port=settings.postgres_port,
        postgres_database=settings.postgres_database,
        postgres_user=settings.postgres_user,
        postgres_password=settings.postgres_password,
        postgres_url=settings.postgres_url,
        postgres_sslmode=settings.postgres_sslmode,
        spark_remote=settings.spark_remote,
        spark_token=settings.spark_token,
        spark_max_result_bytes=settings.spark_max_result_bytes,
        env=env,
    )
    if sql_cache_max_bytes > 0:
        runner = CachingSqlRunner(runner, max_bytes=sql_cache_max_bytes)
    return runner


def load_schema_description(path: str | None, project_dir: str) -> str | None:
    """Load user-provided schema description markdown.

    Parameters
    ----------
    path:
        Explicit path to schema description file.
    project_dir:
        Project directory to look for default file.

    Returns
    -------
    Schema description content, or None if not found.
    """
    text, _ = _load_config_text(path, project_dir, "schema_description.md", "Schema description")
    return text


def load_example_queries(path: str | None, project_dir: str) -> list[dict[str, Any]]:
    """Load example question/SQL pairs from YAML file.

    Parameters
    ----------
    path:
        Explicit path to queries file.
    project_dir:
        Project directory to look for default file.

    Returns
    -------
    List of query dicts with 'question', 'sql', and optional 'expected' keys.
    """
    text, path = _load_config_text(path, project_dir, "queries.yaml", "Example queries file")
    if text is None:
        return []
    try:
        data = yaml.safe_load(text)
    except yaml.YAMLError as e:
        logger.warning(f"Failed to parse {path}: {e}")
        return []
    if data is None:
        # Empty or comment-only YAML — yaml.safe_load returns None.
        # `datasight generate` writes such scaffolds when nothing is detected,
        # so treat this as an empty config rather than warning on every load.
        return []
    if not isinstance(data, list):
        logger.warning(f"Expected a list in {path}, got {type(data).__name__}")
        return []
    valid: list[dict[str, Any]] = []
    for entry in data:
        if isinstance(entry, dict) and "question" in entry and "sql" in entry:
            item: dict[str, Any] = {"question": entry["question"], "sql": entry["sql"].strip()}
            if "expected" in entry:
                item["expected"] = entry["expected"]
            valid.append(item)
    return valid


def load_measure_overrides(path: str | None, project_dir: str) -> list[dict[str, Any]]:  # noqa: C901
    """Load project-level measure overrides from YAML.

    Expected format is a list of mappings with at least ``table`` plus either
    ``column`` for physical measures or ``name`` + ``expression``/``sql_expression``
    for calculated measures. Any of the semantic-measure fields may be overridden.
    """
    text, path = _load_config_text(path, project_dir, "measures.yaml", "Measure overrides file")
    if text is None:
        return []
    try:
        data = yaml.safe_load(text)
    except yaml.YAMLError as e:
        logger.warning(f"Failed to parse {path}: {e}")
        return []
    if data is None:
        # Empty or comment-only YAML — yaml.safe_load returns None.
        # `datasight generate` writes such scaffolds when nothing is detected,
        # so treat this as an empty config rather than warning on every load.
        return []
    if not isinstance(data, list):
        logger.warning(f"Expected a list in {path}, got {type(data).__name__}")
        return []

    valid: list[dict[str, Any]] = []
    for entry in data:
        if not isinstance(entry, dict):
            continue
        table = str(entry.get("table") or "").strip()
        column = str(entry.get("column") or "").strip()
        name = str(entry.get("name") or "").strip()
        expression = str(entry.get("expression") or entry.get("sql_expression") or "").strip()
        if not table or (not column and not (name and expression)):
            continue
        item: dict[str, Any] = {"table": table}
        if column:
            item["column"] = column
        if name:
            item["name"] = name
        if expression:
            item["expression"] = expression
        for key in (
            "role",
            "unit",
            "default_aggregation",
            "average_strategy",
            "weight_column",
            "reason",
            "description",
            "display_name",
            "format",
        ):
            if key in entry:
                item[key] = entry[key]
        for key in ("allowed_aggregations", "forbidden_aggregations"):
            if key in entry and isinstance(entry[key], list):
                item[key] = [str(v) for v in entry[key]]
        if "preferred_chart_types" in entry:
            if isinstance(entry["preferred_chart_types"], list):
                item["preferred_chart_types"] = [str(v) for v in entry["preferred_chart_types"]]
            elif entry["preferred_chart_types"]:
                item["preferred_chart_types"] = [str(entry["preferred_chart_types"])]
        for key in ("additive_across_category", "additive_across_time"):
            if key in entry:
                item[key] = bool(entry[key])
        valid.append(item)
    return valid


def load_schema_config(path: str | None, project_dir: str) -> dict[str, Any] | None:  # noqa: C901
    """Load optional ``schema.yaml`` allowlist for tables and columns.

    Expected format::

        tables:
          - name: orders
          - name: customers
            columns: [id, email, created_at]

    Returns the parsed mapping when present, or ``None`` when the file is
    absent or unparseable. Invalid entries are dropped with a warning.
    """
    text, path = _load_config_text(path, project_dir, "schema.yaml", "Schema config")
    if text is None:
        return None
    try:
        data = yaml.safe_load(text)
    except yaml.YAMLError as e:
        logger.warning(f"Failed to parse {path}: {e}")
        return None
    if not isinstance(data, dict):
        logger.warning(f"Expected a mapping in {path}, got {type(data).__name__}")
        return None

    raw_tables = data.get("tables")
    if raw_tables is None:
        return {"tables": []}
    if not isinstance(raw_tables, list):
        logger.warning(f"Expected 'tables' to be a list in {path}")
        return {"tables": []}

    cleaned: list[dict[str, Any]] = []
    for entry in raw_tables:
        if not isinstance(entry, dict):
            continue
        name = str(entry.get("name") or "").strip()
        if not name:
            continue
        item: dict[str, Any] = {"name": name}
        for key in ("columns", "excluded_columns"):
            if key not in entry:
                continue
            val = entry[key]
            if val is None:
                item[key] = []
            elif isinstance(val, list):
                item[key] = [str(c).strip() for c in val if str(c).strip()]
            else:
                logger.warning(f"schema.yaml: ignoring non-list {key!r} for table {name}")
        cleaned.append(item)
    return {"tables": cleaned}


_VALID_FREQUENCIES = {"PT1H", "PT15M", "PT30M", "P1D", "P1M"}


def load_time_series_config(path: str | None, project_dir: str) -> list[dict[str, Any]]:  # noqa: C901
    """Load time series declarations from YAML.

    Expected format is a list of mappings with at least ``table``,
    ``timestamp_column``, and ``frequency`` (ISO 8601 duration).
    Optional: ``group_columns`` (list of column names) and
    ``time_zone`` (IANA time zone string, default ``UTC``).
    """
    text, path = _load_config_text(path, project_dir, "time_series.yaml", "Time series config")
    if text is None:
        return []
    try:
        data = yaml.safe_load(text)
    except yaml.YAMLError as e:
        logger.warning(f"Failed to parse {path}: {e}")
        return []
    if data is None:
        # Empty or comment-only YAML — yaml.safe_load returns None.
        # `datasight generate` writes such scaffolds when nothing is detected,
        # so treat this as an empty config rather than warning on every load.
        return []
    if not isinstance(data, list):
        logger.warning(f"Expected a list in {path}, got {type(data).__name__}")
        return []

    valid: list[dict[str, Any]] = []
    for entry in data:
        if not isinstance(entry, dict):
            continue
        table = str(entry.get("table") or "").strip()
        timestamp_column = str(entry.get("timestamp_column") or "").strip()
        frequency = str(entry.get("frequency") or "").strip().upper()
        if not table or not timestamp_column or not frequency:
            continue
        if frequency not in _VALID_FREQUENCIES:
            logger.warning(
                f"Unsupported frequency '{frequency}' for {table}.{timestamp_column} "
                f"(expected one of {', '.join(sorted(_VALID_FREQUENCIES))})"
            )
            continue
        item: dict[str, Any] = {
            "table": table,
            "timestamp_column": timestamp_column,
            "frequency": frequency,
        }
        group_columns = entry.get("group_columns")
        if isinstance(group_columns, list):
            item["group_columns"] = [str(v).strip() for v in group_columns if v]
        item["time_zone"] = str(entry.get("time_zone") or "UTC").strip()
        valid.append(item)
    return valid


def load_joins_config(path: str | None, project_dir: str) -> list[dict[str, Any]]:
    """Load declared join relationships from YAML.

    Expected format is a list of mappings with ``child_table``,
    ``child_column``, ``parent_table``, and optionally ``parent_column``
    (defaults to ``id``).
    """
    text, path = _load_config_text(path, project_dir, "joins.yaml", "Joins config")
    if text is None:
        return []
    try:
        data = yaml.safe_load(text)
    except yaml.YAMLError as e:
        logger.warning(f"Failed to parse {path}: {e}")
        return []
    if data is None:
        # Empty or comment-only YAML — yaml.safe_load returns None.
        # `datasight generate` writes such scaffolds when nothing is detected,
        # so treat this as an empty config rather than warning on every load.
        return []
    if not isinstance(data, list):
        logger.warning(f"Expected a list in {path}, got {type(data).__name__}")
        return []

    valid: list[dict[str, Any]] = []
    for entry in data:
        if not isinstance(entry, dict):
            continue
        child_table = str(entry.get("child_table") or "").strip()
        child_column = str(entry.get("child_column") or "").strip()
        parent_table = str(entry.get("parent_table") or "").strip()
        if not child_table or not child_column or not parent_table:
            continue
        valid.append(
            {
                "child_table": child_table,
                "child_column": child_column,
                "parent_table": parent_table,
                "parent_column": str(entry.get("parent_column") or "id").strip(),
            }
        )
    return valid


def format_example_queries(queries: list[dict[str, str]]) -> str:
    """Format example queries as a system prompt section.

    Parameters
    ----------
    queries:
        List of query dicts with 'question' and 'sql' keys.

    Returns
    -------
    Formatted markdown string for the system prompt.
    """
    if not queries:
        return ""
    parts = ["\n### Example Queries\n"]
    parts.append("Use these as reference for writing correct SQL for this database:\n")
    for i, q in enumerate(queries, 1):
        parts.append(f"**Q{i}: {q['question']}**")
        parts.append(f"```sql\n{q['sql']}\n```\n")
    return "\n".join(parts)
