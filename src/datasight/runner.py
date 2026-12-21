"""
SQL runners for datasight.

Provides a common async interface for executing SQL queries against local
DuckDB files, remote Flight SQL servers, PostgreSQL, SQLite databases, or
Apache Spark via Spark Connect.
"""

from __future__ import annotations

import asyncio
import os
import re
import sqlite3
import threading
import time
import uuid
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, Protocol

import duckdb
import pandas as pd
from loguru import logger

from datasight.exceptions import ConnectionError, QueryError, QueryTimeoutError
from datasight.schema_types import ColumnInfo

# Default timeout for SQL queries (seconds). Can be overridden per-runner.
DEFAULT_QUERY_TIMEOUT: float = 120.0

# Default SQL result cache size (1 GiB). 0 disables caching.
DEFAULT_SQL_CACHE_MAX_BYTES: int = 1 << 30

# Default byte cap for Spark Connect results (100 MiB on the wire).
# Spark sits in front of multi-TB datasets, so the client cannot afford to
# materialize an unbounded result. This protects the FastAPI process from
# OOMing when the agent forgets to aggregate.
DEFAULT_SPARK_MAX_RESULT_BYTES: int = 100 * 1024 * 1024

# Type alias for async SQL execution function
RunSql = Callable[[str], Awaitable[pd.DataFrame]]


def _sql_preview(sql: str, max_len: int = 200) -> str:
    """Collapse whitespace and truncate so a SQL log line fits one row."""
    one_line = " ".join(sql.split())
    if len(one_line) <= max_len:
        return one_line
    return one_line[:max_len] + "…"


class SqlRunner(Protocol):
    """Protocol for SQL execution backends."""

    async def run_sql(self, sql: str) -> pd.DataFrame:
        """Execute a SQL query and return results as a DataFrame."""
        ...

    def close(self) -> None:
        """Close the database connection."""
        ...

    async def __aenter__(self) -> "SqlRunner":
        """Enter async context manager."""
        ...

    async def __aexit__(self, exc_type, exc_val, exc_tb) -> None:
        """Exit async context manager."""
        ...


def _duckdb_fetch(conn: duckdb.DuckDBPyConnection, sql: str) -> pd.DataFrame:
    """Run a query, loading the spatial extension if a function in it needs that.

    DuckDB autoloads many extensions, but not spatial. It is installed, which needs
    internet access once per machine and DuckDB version, only if it can't be loaded.
    """
    try:
        return conn.execute(sql).fetchdf()
    except duckdb.CatalogException as e:
        if "exists in the spatial extension" not in str(e):
            raise
        try:
            try:
                conn.execute("LOAD spatial")
            except duckdb.Error:
                logger.info("Installing the DuckDB spatial extension")
                conn.execute("INSTALL spatial")
                conn.execute("LOAD spatial")
        except duckdb.Error as load_error:
            msg = (
                f"This query needs DuckDB's spatial extension, which failed to load: {load_error}"
            )
            raise QueryError(msg) from e
    return conn.execute(sql).fetchdf()


def _duckdb_config() -> dict[str, Any]:
    """Operator limits for DuckDB from ``DUCKDB_THREADS`` and ``DUCKDB_MEMORY_LIMIT``."""
    config = {
        "threads": os.environ.get("DUCKDB_THREADS", "").strip(),
        "memory_limit": os.environ.get("DUCKDB_MEMORY_LIMIT", "").strip(),
        "extension_directory": os.environ.get("DUCKDB_EXTENSION_DIRECTORY", "").strip(),
    }
    return {k: v for k, v in config.items() if v}


def _sql_string_list(values: list[str]) -> str:
    return "[" + ", ".join("'" + v.replace("'", "''") + "'" for v in values) + "]"


def _allowed_location(location: str) -> str:
    """``location`` as DuckDB compares it: remote URLs as given, local paths resolved."""
    return location if "://" in location else str(Path(location).resolve())


def allowed_duckdb_dirs() -> list[str]:
    """Directories (or ``s3://`` prefixes) from ``DATASIGHT_DUCKDB_ALLOWED_DIRS``.

    Entries are separated by ``os.pathsep``; the ``:`` in ``s3://`` does not separate.
    """
    raw = os.environ.get("DATASIGHT_DUCKDB_ALLOWED_DIRS", "")
    entries = re.split(rf"{re.escape(os.pathsep)}(?!//)", raw)
    dirs = []
    for entry in filter(None, (e.strip() for e in entries)):
        location = _allowed_location(entry)
        sep = "/" if "://" in location else os.sep
        dirs.append(location.rstrip(sep) + sep)
    return dirs


def restrict_duckdb_file_access(conn: duckdb.DuckDBPyConnection, database_path: str) -> None:
    """Limit a connection to its database and ``DATASIGHT_DUCKDB_ALLOWED_DIRS``.

    In hosted mode users run arbitrary SQL. Unrestricted, DuckDB can read and
    write any file the server can, including the project's ``.env`` and the
    process environment (API keys), and, for a database on S3, any object the
    server's AWS credentials reach. Extensions are loaded first: none can load
    later. The settings are locked, so SQL cannot undo them. A database
    attached before this call stays readable.

    Connections to one file in one process share a DuckDB instance; a later
    runner finds it already locked and, if external access is off, reuses it.
    """
    locked = conn.execute("SELECT current_setting('lock_configuration')").fetchone()
    if locked and locked[0]:
        external = conn.execute("SELECT current_setting('enable_external_access')").fetchone()
        if external and external[0]:
            msg = f"DuckDB configuration for {database_path} is locked with file access enabled"
            raise duckdb.InvalidInputException(msg)
        return
    for extension in ("spatial", "json", "icu"):
        try:
            conn.load_extension(extension)
        except duckdb.Error:
            pass
    allowed = _sql_string_list([_allowed_location(database_path)])
    conn.execute(f"SET allowed_paths = {allowed}")
    dirs = allowed_duckdb_dirs()
    if dirs:
        conn.execute(f"SET allowed_directories = {_sql_string_list(dirs)}")
    conn.execute("SET enable_external_access = false")
    conn.execute("SET lock_configuration = true")


def _hosted() -> bool:
    from datasight.web.hosted import is_hosted

    return is_hosted()


def is_s3_path(path: str) -> bool:
    """Return True for ``s3://`` URIs, the only remote project location supported."""
    return path.startswith("s3://")


def connect_duckdb_s3() -> duckdb.DuckDBPyConnection:
    """Open an in-memory DuckDB connection that can read ``s3://`` paths.

    Credentials come from the standard AWS chain (environment variables,
    profile, or an instance or task role). ``DUCKDB_EXTENSION_DIRECTORY``
    points at preinstalled extensions on read-only filesystems.

    These always come from the server process, never from a project's .env:
    hosted mode does not copy a project's .env into ``os.environ``, so S3
    access is the operator's (shell, ``~/.aws``, or instance role). Locally a
    project's .env is loaded into ``os.environ`` and so does apply.
    """
    extension_dir = os.environ.get("DUCKDB_EXTENSION_DIRECTORY")
    conn = duckdb.connect(config={"extension_directory": extension_dir} if extension_dir else {})
    for extension in ("httpfs", "aws"):
        try:
            conn.load_extension(extension)
        except duckdb.Error:
            conn.install_extension(extension)
            conn.load_extension(extension)
    conn.execute("CREATE SECRET (TYPE s3, PROVIDER credential_chain)")
    return conn


class DuckDBRunner:
    """Execute SQL against a local DuckDB file, or one attached read-only from S3."""

    def __init__(self, database_path: str, query_timeout: float = DEFAULT_QUERY_TIMEOUT):
        self._database_path = database_path
        self._conn: duckdb.DuckDBPyConnection | None = None
        # Catalog each cursor must USE (cursors start in the default one).
        self._catalog: str | None = None
        self._query_timeout = query_timeout
        self.special_identifiers: list[str] | None = None
        self._connect()

    def _connect(self) -> None:
        """Establish connection to DuckDB."""
        try:
            if is_s3_path(self._database_path):
                # Read in place over HTTP range requests; nothing is downloaded.
                self._conn = connect_duckdb_s3()
                for name, value in _duckdb_config().items():
                    self._conn.execute(f"SET {name} = '{value}'")
                escaped = self._database_path.replace("'", "''")
                self._conn.execute(f"ATTACH '{escaped}' AS project (READ_ONLY)")
                self._conn.execute("USE project")
                self._catalog = "project"
                if _hosted():
                    restrict_duckdb_file_access(self._conn, self._database_path)
            else:
                self._conn = duckdb.connect(
                    self._database_path, read_only=True, config=_duckdb_config()
                )
                if _hosted():
                    restrict_duckdb_file_access(self._conn, self._database_path)
            logger.info(f"Connected to DuckDB: {self._database_path}")
        except duckdb.Error as e:
            msg = f"Failed to connect to DuckDB: {e}"
            raise ConnectionError(msg) from e

    def close(self) -> None:
        """Close the database connection."""
        if self._conn:
            try:
                self._conn.close()
            except duckdb.Error:
                pass  # Ignore errors on close
            self._conn = None

    def __enter__(self) -> "DuckDBRunner":
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.close()

    async def __aenter__(self) -> "DuckDBRunner":
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb) -> None:
        self.close()

    def _cursor(self) -> duckdb.DuckDBPyConnection:
        """A connection of its own for one query: one connection is not thread-safe."""
        if self._conn is None:
            msg = "DuckDBRunner is closed"
            raise ConnectionError(msg)
        cursor = self._conn.cursor()
        if self._catalog:
            cursor.execute(f"USE {self._catalog}")
        return cursor

    def _execute(self, sql: str, cursor: duckdb.DuckDBPyConnection | None = None) -> pd.DataFrame:
        """Execute SQL synchronously on ``cursor`` (default: a new one), then close it."""
        cursor = cursor or self._cursor()
        if self.special_identifiers:
            from datasight.identifiers import quote_special_identifiers

            sql = quote_special_identifiers(sql, self.special_identifiers)
        # Per-query logs at DEBUG: a single inspect / generate run can fire
        # hundreds of these and they drown out genuinely interesting INFO
        # output. Run with -v (or LOG_LEVEL=DEBUG) to surface them.
        logger.debug(f"DuckDB query: {_sql_preview(sql)}")
        t0 = time.perf_counter()
        try:
            df = _duckdb_fetch(cursor, sql)
        except duckdb.Error as e:
            logger.debug(f"DuckDB query error: {e}\nSQL: {sql[:500]}")
            raise QueryError(str(e)) from e
        finally:
            cursor.close()
        elapsed_ms = (time.perf_counter() - t0) * 1000
        logger.debug(
            f"DuckDB returned {len(df)} rows, {len(df.columns)} cols in {elapsed_ms:.0f}ms"
        )
        return df

    async def run_sql(self, sql: str) -> pd.DataFrame:
        """Execute SQL asynchronously with timeout."""
        cursor = self._cursor()
        try:
            return await asyncio.wait_for(
                asyncio.to_thread(self._execute, sql, cursor),
                timeout=self._query_timeout,
            )
        except asyncio.CancelledError:
            cursor.interrupt()  # the caller gave up: stop the query, not just the wait
            raise
        except TimeoutError:
            # Without this the query keeps running in its thread.
            cursor.interrupt()
            msg = (
                f"Query timed out after {self._query_timeout:.0f}s. "
                "Try a simpler query or add filters to reduce the result set."
            )
            raise QueryTimeoutError(msg) from None


class EphemeralDuckDBRunner:
    """Execute SQL against an in-memory DuckDB connection.

    Used for ephemeral "explore" sessions where users want to quickly
    analyze CSV/Parquet files without setting up a project.
    """

    def __init__(
        self, conn: duckdb.DuckDBPyConnection, query_timeout: float = DEFAULT_QUERY_TIMEOUT
    ):
        """Initialize with an existing DuckDB connection.

        Parameters
        ----------
        conn:
            An existing DuckDB connection (typically in-memory).
        query_timeout:
            Maximum seconds to wait for a query to complete.
        """
        self._conn = conn
        self._query_timeout = query_timeout
        self.special_identifiers: list[str] | None = None

    def close(self) -> None:
        """Close the database connection."""
        if self._conn:
            try:
                self._conn.close()
            except duckdb.Error:
                pass
            self._conn = None

    def __enter__(self) -> "EphemeralDuckDBRunner":
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.close()

    async def __aenter__(self) -> "EphemeralDuckDBRunner":
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb) -> None:
        self.close()

    def _execute(self, sql: str) -> pd.DataFrame:
        """Execute SQL synchronously."""
        if self._conn is None:
            msg = "EphemeralDuckDBRunner is closed"
            raise ConnectionError(msg)
        if self.special_identifiers:
            from datasight.identifiers import quote_special_identifiers

            sql = quote_special_identifiers(sql, self.special_identifiers)
        # Per-query logs at DEBUG: a single inspect / generate run can fire
        # hundreds of these and they drown out genuinely interesting INFO
        # output. Run with -v (or LOG_LEVEL=DEBUG) to surface them.
        logger.debug(f"DuckDB query: {_sql_preview(sql)}")
        t0 = time.perf_counter()
        try:
            df = _duckdb_fetch(self._conn, sql)
        except duckdb.Error as e:
            logger.debug(f"DuckDB query error: {e}\nSQL: {sql[:500]}")
            raise QueryError(str(e)) from e
        elapsed_ms = (time.perf_counter() - t0) * 1000
        logger.debug(
            f"DuckDB returned {len(df)} rows, {len(df.columns)} cols in {elapsed_ms:.0f}ms"
        )
        return df

    async def run_sql(self, sql: str) -> pd.DataFrame:
        """Execute SQL asynchronously with timeout."""
        try:
            return await asyncio.wait_for(
                asyncio.to_thread(self._execute, sql),
                timeout=self._query_timeout,
            )
        except TimeoutError:
            msg = (
                f"Query timed out after {self._query_timeout:.0f}s. "
                "Try a simpler query or add filters to reduce the result set."
            )
            raise QueryTimeoutError(msg) from None


class SQLiteRunner:
    """Execute SQL against a local SQLite file."""

    def __init__(self, database_path: str, query_timeout: float = DEFAULT_QUERY_TIMEOUT):
        self._database_path = database_path
        self._conn: sqlite3.Connection | None = None
        self._query_timeout = query_timeout
        self.special_identifiers: list[str] | None = None
        self._connect()

    def _connect(self) -> None:
        """Establish connection to SQLite."""
        try:
            if _hosted():
                # Users run arbitrary SQL: read-only, so they can't change the shared data.
                uri = f"{Path(self._database_path).resolve().as_uri()}?mode=ro"
                self._conn = sqlite3.connect(uri, uri=True, check_same_thread=False)
            else:
                self._conn = sqlite3.connect(self._database_path, check_same_thread=False)
            # One connection, used only by this one-thread executor: queries queue
            # here rather than block the shared default executor's threads.
            # ponytail: one SQLite query at a time; a connection per query if that is slow.
            self._executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="sqlite")
            if _hosted():
                # Users run arbitrary SQL: ATTACH would open any file the server can.
                self._conn.setlimit(sqlite3.SQLITE_LIMIT_ATTACHED, 0)
            self._conn.row_factory = sqlite3.Row
            logger.info(f"Connected to SQLite: {self._database_path}")
        except sqlite3.Error as e:
            msg = f"Failed to connect to SQLite: {e}"
            raise ConnectionError(msg) from e

    def close(self) -> None:
        """Close the database connection."""
        conn, self._conn = self._conn, None  # queries still queued now fail fast
        if conn is None:
            return

        def close_quietly() -> None:
            try:
                conn.close()
            except sqlite3.Error:
                pass  # Ignore errors on close

        # Close on the query thread, after any running query: closing a SQLite
        # connection while another thread uses it can crash the process.
        self._executor.submit(close_quietly)
        self._executor.shutdown(wait=False)

    def __enter__(self) -> "SQLiteRunner":
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.close()

    async def __aenter__(self) -> "SQLiteRunner":
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb) -> None:
        self.close()

    def _execute(self, sql: str) -> pd.DataFrame:
        """Execute SQL synchronously."""
        if self._conn is None:
            msg = "SQLiteRunner is closed"
            raise ConnectionError(msg)
        if self.special_identifiers:
            from datasight.identifiers import quote_special_identifiers

            sql = quote_special_identifiers(sql, self.special_identifiers)
        # A running query stops itself at the deadline: the wait_for in run_sql
        # can't stop it, and it would hold this runner's only thread.
        conn = self._conn  # close() may clear self._conn meanwhile
        deadline = time.monotonic() + self._query_timeout
        conn.set_progress_handler(lambda: time.monotonic() > deadline, 10_000)
        try:
            cursor = conn.execute(sql)
            rows = cursor.fetchall()
            if not rows:
                cols = [desc[0] for desc in cursor.description] if cursor.description else []
                return pd.DataFrame(columns=cols)
            cols = [desc[0] for desc in cursor.description]
            return pd.DataFrame(rows, columns=cols)
        except sqlite3.Error as e:
            if time.monotonic() > deadline and "interrupted" in str(e):
                msg = (
                    f"Query timed out after {self._query_timeout:.0f}s. "
                    "Try a simpler query or add filters to reduce the result set."
                )
                raise QueryTimeoutError(msg) from None
            logger.debug(f"SQLite query error: {e}\nSQL: {sql[:500]}")
            raise QueryError(str(e)) from e
        finally:
            conn.set_progress_handler(None, 0)

    async def run_sql(self, sql: str) -> pd.DataFrame:
        """Execute SQL asynchronously with timeout."""
        if self._conn is None:
            msg = "SQLiteRunner is closed"
            raise ConnectionError(msg)
        try:
            return await asyncio.wait_for(
                asyncio.get_running_loop().run_in_executor(self._executor, self._execute, sql),
                timeout=self._query_timeout,
            )
        except TimeoutError:
            msg = (
                f"Query timed out after {self._query_timeout:.0f}s. "
                "Try a simpler query or add filters to reduce the result set."
            )
            raise QueryTimeoutError(msg) from None


class PostgresRunner:
    """Execute SQL against a PostgreSQL database using psycopg."""

    def __init__(
        self,
        *,
        host: str = "localhost",
        port: int = 5432,
        dbname: str = "",
        user: str = "",
        password: str = "",
        url: str = "",
        sslmode: str = "prefer",
        query_timeout: float = DEFAULT_QUERY_TIMEOUT,
        read_only: bool = False,
    ):
        import psycopg

        self._connect_args: dict[str, Any] = {
            "host": host,
            "port": port,
            "dbname": dbname,
            "user": user,
            "password": password,
            "url": url,
            "sslmode": sslmode,
            "query_timeout": query_timeout,
        }
        self._read_only = read_only

        self._conn = None
        self._psycopg = psycopg
        self._query_timeout = query_timeout
        self._connection_info = f"{host}:{port}/{dbname}" if not url else "via URL"
        self.mixed_case_identifiers: dict[str, str] | None = None
        self.special_identifiers: list[str] | None = None

        try:
            if url:
                self._conn = psycopg.connect(url, autocommit=True)
                logger.info("Connected to PostgreSQL via URL")
            else:
                self._conn = psycopg.connect(
                    host=host,
                    port=port,
                    dbname=dbname,
                    user=user,
                    password=password,
                    sslmode=sslmode,
                    autocommit=True,
                )
                logger.info(f"Connected to PostgreSQL: {host}:{port}/{dbname}")
        except psycopg.Error as e:
            msg = f"Failed to connect to PostgreSQL: {e}"
            raise ConnectionError(msg) from e

    def close(self) -> None:
        """Close the database connection."""
        if self._conn:
            try:
                self._conn.close()
            except Exception:
                pass  # Ignore errors on close
            self._conn = None

    def read_only_copy(self) -> "PostgresRunner":
        """Open a second connection that runs every query in a read-only transaction."""
        copy = PostgresRunner(**self._connect_args, read_only=True)
        copy.mixed_case_identifiers = self.mixed_case_identifiers
        copy.special_identifiers = self.special_identifiers
        return copy

    def __enter__(self) -> "PostgresRunner":
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.close()

    async def __aenter__(self) -> "PostgresRunner":
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb) -> None:
        self.close()

    def _execute(self, sql: str) -> pd.DataFrame:
        """Execute SQL synchronously."""
        if self._conn is None:
            msg = "PostgresRunner is closed"
            raise ConnectionError(msg)
        if self.special_identifiers:
            from datasight.identifiers import quote_special_identifiers

            sql = quote_special_identifiers(sql, self.special_identifiers)
        if self.mixed_case_identifiers:
            from datasight.identifiers import quote_mixed_case_identifiers

            sql = quote_mixed_case_identifiers(sql, self.mixed_case_identifiers)
        try:
            if not self._read_only:
                return self._fetch(sql)
            # A transaction per query, not a session default: a SELECT can change
            # the default with set_config() but not its own transaction's mode.
            with self._conn.transaction(force_rollback=True):
                self._conn.execute("SET TRANSACTION READ ONLY")
                return self._fetch(sql)
        except self._psycopg.Error as e:
            logger.debug(f"PostgreSQL query error: {e}\nSQL: {sql[:500]}")
            raise QueryError(str(e)) from e

    def _fetch(self, sql: str) -> pd.DataFrame:
        assert self._conn is not None
        cursor = self._conn.execute(sql)  # ty: ignore[no-matching-overload]
        rows = cursor.fetchall()
        cols = [desc[0] for desc in cursor.description] if cursor.description else []
        return pd.DataFrame(rows, columns=cols) if rows else pd.DataFrame(columns=cols)

    async def run_sql(self, sql: str) -> pd.DataFrame:
        """Execute SQL asynchronously with timeout."""
        try:
            return await asyncio.wait_for(
                asyncio.to_thread(self._execute, sql),
                timeout=self._query_timeout,
            )
        except TimeoutError:
            msg = (
                f"Query timed out after {self._query_timeout:.0f}s. "
                "Try a simpler query or add filters to reduce the result set."
            )
            raise QueryTimeoutError(msg) from None


class FlightSqlRunner:
    """Execute SQL against a remote Flight SQL server via ADBC."""

    def __init__(
        self,
        uri: str = "grpc://localhost:31337",
        token: str | None = None,
        username: str | None = None,
        password: str | None = None,
        timeout: float = 30.0,
    ):
        self.uri = uri
        self.token = token
        self.username = username
        self.password = password
        self.timeout = timeout
        self._conn = None
        self._connect()

    def _connect(self) -> None:
        """Establish connection to the Flight SQL server."""
        try:
            import adbc_driver_flightsql.dbapi as flightsql

            db_kwargs = {}
            if self.username:
                db_kwargs["username"] = self.username
            if self.password:
                db_kwargs["password"] = self.password
            if self.token:
                db_kwargs["authorization"] = f"Bearer {self.token}"

            self._conn = flightsql.connect(uri=self.uri, db_kwargs=db_kwargs)
            logger.info(f"Connected to Flight SQL server: {self.uri}")
        except Exception as e:
            logger.exception("Flight SQL connection error")
            msg = f"Failed to connect to Flight SQL server: {e}"
            raise ConnectionError(msg) from e

    def close(self) -> None:
        """Close the database connection."""
        if self._conn:
            try:
                self._conn.close()
            except Exception:
                pass  # Ignore errors on close
            self._conn = None

    def __enter__(self) -> "FlightSqlRunner":
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.close()

    async def __aenter__(self) -> "FlightSqlRunner":
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb) -> None:
        self.close()

    def get_table_names(self) -> list[str]:
        """Use the ADBC GetObjects RPC to list tables."""
        if self._conn is None:
            msg = "FlightSqlRunner is closed"
            raise ConnectionError(msg)
        try:
            objects = self._conn.adbc_get_objects().read_all()
            names = []
            for catalog_batch in objects.column("catalog_db_schemas"):
                if catalog_batch is None:
                    continue
                for schema_entry in catalog_batch:
                    tables = schema_entry["db_schema_tables"]
                    if tables is None:
                        continue
                    for table_entry in tables:
                        names.append(table_entry["table_name"].as_py())
            return names
        except Exception as e:
            logger.debug(f"Flight SQL GetObjects error: {e}")
            msg = f"Failed to get table names: {e}"
            raise QueryError(msg) from e

    def _execute(self, sql: str) -> pd.DataFrame:
        """Execute SQL synchronously."""
        if self._conn is None:
            msg = "FlightSqlRunner is closed"
            raise ConnectionError(msg)
        sql = sql.strip().rstrip(";")
        logger.debug(f"Flight SQL query: {sql[:200]}")
        try:
            cursor = self._conn.cursor()
            cursor.execute(sql)
            table = cursor.fetch_arrow_table()
            df = table.to_pandas()
            logger.debug(f"Flight SQL returned {len(df)} rows, {len(df.columns)} columns")
            return df
        except Exception as e:
            logger.debug(f"Flight SQL query error: {e}\nSQL: {sql[:500]}")
            raise QueryError(str(e)) from e

    async def run_sql(self, sql: str) -> pd.DataFrame:
        """Execute SQL asynchronously with timeout."""
        try:
            return await asyncio.wait_for(
                asyncio.to_thread(self._execute, sql),
                timeout=self.timeout,
            )
        except TimeoutError:
            msg = (
                f"Query timed out after {self.timeout:.0f}s. "
                "Try a simpler query or add filters to reduce the result set."
            )
            raise QueryTimeoutError(msg) from None


class SparkConnectRunner:
    """Execute SQL against an Apache Spark cluster via Spark Connect.

    Streams Arrow batches from the server and stops once the accumulated
    result exceeds ``max_result_bytes``. The returned DataFrame carries
    ``df.attrs['truncated'] = True`` and ``df.attrs['truncation_reason']``
    when truncation occurred so the UI can surface that to the user.

    Cancellation on timeout uses Spark Connect's tag-based interrupt API
    (``addTag`` / ``interruptTag``), which actually frees cluster resources
    rather than just abandoning the gRPC stream client-side.
    """

    def __init__(
        self,
        remote: str = "sc://localhost:15002",
        *,
        token: str | None = None,
        max_result_bytes: int = DEFAULT_SPARK_MAX_RESULT_BYTES,
        query_timeout: float = DEFAULT_QUERY_TIMEOUT,
        spark: Any = None,
    ):
        self._remote = remote
        self._token = token
        self._max_result_bytes = max(0, int(max_result_bytes))
        self._query_timeout = query_timeout
        self._spark: Any = spark
        if self._spark is None:
            self._connect()

    def _connect(self) -> None:
        try:
            from pyspark.sql import SparkSession  # ty: ignore[import-not-found]
        except ImportError as e:
            msg = (
                "Spark Connect support requires pyspark. "
                "Install with: pip install 'datasight[spark]'"
            )
            raise ConnectionError(msg) from e
        try:
            builder = SparkSession.builder.remote(self._remote)
            if self._token:
                builder = builder.config("spark.connect.client.token", self._token)
            self._spark = builder.getOrCreate()
            self._probe_connection(self._spark, self._remote)
            logger.info(f"Connected to Spark Connect: {self._remote}")
            self._enable_ansi_quoted_identifiers(self._spark)
            self._log_session_info(self._spark)
        except ConnectionError:
            raise
        except Exception as e:
            logger.exception("Spark Connect connection error")
            msg = f"Failed to connect to Spark Connect: {e}"
            raise ConnectionError(msg) from e

    @staticmethod
    def _probe_connection(spark: Any, remote: str, timeout: float = 5.0) -> None:
        """Force a tiny gRPC round-trip so we fail loudly if the server is down.

        ``SparkSession.builder.remote(...).getOrCreate()`` is lazy — it
        returns immediately even if no Connect server is listening. The
        first real call (a query, conf lookup, or even ``spark.version``)
        is what blocks. Without this probe a missing/down server looks
        like "Connected to Spark Connect …" followed by a multi-minute
        hang. Probing here turns it into a fast, actionable error.
        """
        import queue

        result_q: queue.Queue = queue.Queue(maxsize=1)

        def _ping() -> None:
            try:
                # spark.version is a synchronous gRPC call to the server.
                _ = spark.version
                result_q.put(("ok", None))
            except Exception as e:
                result_q.put(("error", e))

        threading.Thread(target=_ping, daemon=True).start()
        try:
            status, payload = result_q.get(timeout=timeout)
        except queue.Empty:
            msg = (
                f"Could not reach Spark Connect server at {remote} within "
                f"{timeout:.0f}s. Is the Connect server actually running and "
                "listening on that host/port? "
                "(start-connect-server.sh on the cluster, then re-check the "
                "URI in your .env)"
            )
            raise ConnectionError(msg) from None
        if status == "error":
            msg = f"Spark Connect server at {remote} rejected the handshake: {payload}"
            raise ConnectionError(msg)

    @staticmethod
    def _enable_ansi_quoted_identifiers(spark: Any) -> None:
        """Make Spark accept ``"name"`` as an identifier, not a string literal.

        Spark's default SQL parser treats double-quoted text as a string
        literal (it expects backticks for quoted identifiers). The rest
        of datasight — and the SQL the LLM agent writes — uses the SQL
        standard ``"identifier"`` form, which Spark rejects with
        PARSE_SYNTAX_ERROR. Setting this session-level config flips
        Spark's behavior to the standard interpretation. Available
        on Spark 3.4+; ANSI mode (default in Spark 4.0) must be on.
        """
        key = "spark.sql.ansi.doubleQuotedIdentifiers"
        try:
            spark.conf.set(key, "true")
            logger.info(f"Set {key}=true so Spark accepts SQL-standard quoted identifiers")
        except Exception as e:
            logger.warning(
                f"Could not set {key}: {e}. Queries that use double-quoted "
                "identifiers may fail. Workaround: enable ANSI mode on the "
                "Connect server, or upgrade Spark to 3.4+."
            )

    @staticmethod
    def _log_session_info(spark: Any) -> None:  # noqa: C901
        """Log Spark session details so users can verify they're distributed.

        Surfaces version, master URL, app id, parallelism, and executor
        configuration. When ``spark.master`` starts with ``local`` the Connect
        server is running all work in one JVM — a common "why is only one
        node busy" cause — so we log a loud warning pointing at the fix.

        Each property and config is fetched via a synchronous gRPC call
        to the Connect server, so we log per-key progress (in case one
        hangs) and time-bound the whole probe so a slow cluster cannot
        freeze the CLI. If the probe times out, the connection is still
        usable; only the diagnostics are skipped. Runs on a daemon thread
        so a hung gRPC call doesn't keep the process alive.
        """
        import queue

        logger.info("Fetching Spark session info (one gRPC call per property)…")

        def _gather() -> dict[str, Any]:
            info: dict[str, Any] = {}
            try:
                info["version"] = getattr(spark, "version", None)
                logger.info(f"  spark.version = {info['version']}")
            except Exception as e:
                info["version"] = None
                logger.info(f"  spark.version unavailable: {e}")

            keys = [
                "spark.master",
                "spark.app.name",
                "spark.app.id",
                "spark.default.parallelism",
                "spark.sql.shuffle.partitions",
                "spark.executor.instances",
                "spark.executor.cores",
                "spark.executor.memory",
                "spark.dynamicAllocation.enabled",
                "spark.dynamicAllocation.minExecutors",
                "spark.dynamicAllocation.maxExecutors",
            ]
            conf = getattr(spark, "conf", None)
            for key in keys:
                if conf is None:
                    info[key] = None
                    continue
                try:
                    info[key] = conf.get(key)
                except Exception:
                    # conf.get raises on unset keys in some Spark versions;
                    # treat that as "not configured" rather than failing.
                    info[key] = None
                logger.info(f"  {key} = {info[key]}")
            return info

        result_q: queue.Queue = queue.Queue(maxsize=1)

        def _runner() -> None:
            try:
                result_q.put(("ok", _gather()))
            except Exception as e:
                result_q.put(("error", e))

        # Daemon thread: if the gRPC calls hang forever the process can
        # still exit cleanly when the rest of datasight finishes.
        threading.Thread(target=_runner, daemon=True).start()
        try:
            status, payload = result_q.get(timeout=30.0)
        except queue.Empty:
            logger.warning(
                "Spark session-info probe timed out after 30s — the Connect "
                "server is responding slowly. Skipping the diagnostic block; "
                "the connection itself should still be usable."
            )
            return
        if status == "error":
            logger.warning(f"Spark session-info probe failed: {payload}")
            return
        info: dict[str, Any] = payload

        master = str(info.get("spark.master") or "")
        if master.startswith("local"):
            logger.warning(
                f"Spark master is '{master}' — the Connect server is running "
                "all work in one JVM on the driver node. If you expected "
                "distributed execution, set spark.master on the Connect "
                "server (e.g. spark://master:7077, yarn, or k8s://...) "
                "and restart it."
            )

    def close(self) -> None:
        if self._spark is not None:
            try:
                self._spark.stop()
            except Exception:
                # Best-effort cleanup: session may already be dead, and a
                # failure here would mask the real error from the caller.
                pass
            self._spark = None

    def __enter__(self) -> "SparkConnectRunner":
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.close()

    async def __aenter__(self) -> "SparkConnectRunner":
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb) -> None:
        self.close()

    def get_table_names(self) -> list[str]:
        """List tables via ``spark.catalog.listTables()``.

        Spark's ``SHOW TABLES`` returns ``namespace | tableName | isTemporary``,
        so the generic first-column strategy in ``schema._get_table_names``
        would pick up database names instead of table names. The catalog
        API returns structured ``Table`` objects with a stable ``.name``.
        """
        if self._spark is None:
            msg = "SparkConnectRunner is closed"
            raise ConnectionError(msg)
        try:
            tables = self._spark.catalog.listTables()
        except Exception as e:
            logger.debug(f"Spark catalog.listTables error: {e}")
            msg = f"Failed to list Spark tables: {e}"
            raise QueryError(msg) from e
        names: list[str] = []
        for t in tables:
            name = getattr(t, "name", None)
            if name:
                names.append(str(name))
        return names

    async def get_row_count(self, table: str) -> int | None:  # noqa: ARG002
        """Skip row counts for Spark.

        A naive ``SELECT COUNT(*)`` on a multi-TB partitioned table kicks
        off a full cluster job at introspection time, which is exactly
        the foot-gun the byte-cap design exists to prevent. Return None
        so the schema prompt simply omits row counts for Spark tables.
        Statistics from ``DESCRIBE TABLE EXTENDED`` could be wired in
        here later if we need approximate counts.
        """
        return None

    def get_columns(self, table: str) -> list[ColumnInfo]:
        """Return ``ColumnInfo`` for ``table`` via ``spark.catalog.listColumns()``.

        The generic SQL probes in ``schema._get_columns`` (DESCRIBE
        "name", information_schema.columns, PRAGMA table_info) all use
        DuckDB / Postgres / SQLite syntax that Spark rejects with
        PARSE_SYNTAX_ERROR or TABLE_OR_VIEW_NOT_FOUND. Spark's catalog
        API returns the same information without any SQL.
        """
        if self._spark is None:
            msg = "SparkConnectRunner is closed"
            raise ConnectionError(msg)
        try:
            columns = self._spark.catalog.listColumns(table)
        except Exception as e:
            logger.debug(f"Spark catalog.listColumns({table}) error: {e}")
            msg = f"Failed to list Spark columns for {table}: {e}"
            raise QueryError(msg) from e
        result: list[ColumnInfo] = []
        for c in columns:
            result.append(
                ColumnInfo(
                    name=str(getattr(c, "name", "")),
                    dtype=str(getattr(c, "dataType", "") or "UNKNOWN"),
                    nullable=bool(getattr(c, "nullable", True)),
                )
            )
        return result

    @staticmethod
    def _iter_arrow_batches(spark: Any, sdf: Any):
        """Yield ``pyarrow.RecordBatch`` from a Spark DataFrame.

        Uses the Spark Connect client's streaming iterator so we can stop
        before materializing the full result. Falling back to ``toArrow()`` /
        ``toPandas()`` would defeat the byte cap (they fully materialize the
        result client-side).

        The iterator yields a ``StructType`` schema first, then one ``pa.Table``
        per Arrow batch; we skip the schema and flatten each table to its
        underlying batches. pyspark 4.0 also requires a ``Plan`` protobuf, so
        we convert the DataFrame's ``LogicalPlan`` with ``to_proto(client)``.

        Wraps the underlying gRPC iterator in a try/finally so early-exit on
        truncation/timeout releases the server stream instead of leaving it
        open until GC.
        """
        import pyarrow as pa

        client = spark.client
        plan_proto = sdf._plan.to_proto(client)
        table_iter = client.to_table_as_iterator(plan_proto, observations={})
        try:
            for item in table_iter:
                if not isinstance(item, pa.Table):
                    continue
                for batch in item.to_batches():
                    yield batch
        finally:
            for name in ("close", "cancel"):
                method = getattr(table_iter, name, None)
                if callable(method):
                    try:
                        method()
                    except Exception:
                        # Best-effort cleanup; do not mask iteration errors.
                        pass
                    break

    def _execute(self, sql: str) -> pd.DataFrame:  # noqa: C901
        if self._spark is None:
            msg = "SparkConnectRunner is closed"
            raise ConnectionError(msg)
        import pyarrow as pa

        sql = sql.strip().rstrip(";")
        logger.debug(f"Spark SQL: {sql[:200]}")
        try:
            sdf = self._spark.sql(sql)
            columns = list(getattr(sdf, "columns", []) or [])
            iterator = self._iter_arrow_batches(self._spark, sdf)
            batches: list[pa.RecordBatch] = []
            schema: pa.Schema | None = None
            total_bytes = 0
            truncated = False
            try:
                for batch in iterator:
                    # Check the cap *before* appending so the returned result
                    # is a true upper bound (cap=0 → zero-row truncated result).
                    if total_bytes + batch.nbytes > self._max_result_bytes:
                        truncated = True
                        break
                    if schema is None:
                        schema = batch.schema
                    batches.append(batch)
                    total_bytes += batch.nbytes
            finally:
                close = getattr(iterator, "close", None)
                if close is not None:
                    try:
                        close()
                    except Exception:
                        # Iterator cleanup is best-effort; don't mask any
                        # primary exception raised during iteration.
                        pass
        except QueryError:
            raise
        except Exception as e:
            logger.debug(f"Spark SQL error: {e}\nSQL: {sql[:500]}")
            raise QueryError(str(e)) from e

        if not batches:
            # No data, but preserve the column list so downstream UI and
            # schema logic still sees the shape of the result.
            df = pd.DataFrame(columns=columns)
            if truncated:
                df.attrs["truncated"] = True
                df.attrs["truncation_reason"] = (
                    f"Result exceeded {self._max_result_bytes:,} bytes before any "
                    "batch could be returned. Add aggregation or a tighter LIMIT."
                )
            return df
        table = pa.Table.from_batches(batches, schema=schema)
        df = table.to_pandas()
        if truncated:
            df.attrs["truncated"] = True
            df.attrs["truncation_reason"] = (
                f"Result exceeded {self._max_result_bytes:,} bytes "
                f"({total_bytes:,} bytes streamed). Add aggregation or a tighter "
                "LIMIT to your question to see the full answer."
            )
            logger.warning(
                f"Spark result truncated at {total_bytes:,} bytes ({len(df):,} rows returned)"
            )
        else:
            logger.debug(f"Spark returned {len(df)} rows, {len(df.columns)} columns")
        return df

    async def run_sql(self, sql: str) -> pd.DataFrame:
        if self._spark is None:
            msg = "SparkConnectRunner is closed"
            raise ConnectionError(msg)

        # Tag every query so we can interrupt server-side on timeout. Without
        # this, asyncio.wait_for cancels the local task but the gRPC call and
        # underlying Spark job keep running and burning cluster resources.
        tag = f"datasight-{uuid.uuid4().hex}"
        spark = self._spark
        add_tag = getattr(spark, "addTag", None)
        remove_tag = getattr(spark, "removeTag", None)
        interrupt_tag = getattr(spark, "interruptTag", None)

        def _exec() -> pd.DataFrame:
            if add_tag is not None:
                try:
                    add_tag(tag)
                except Exception:
                    # Tag API is best-effort: without it we lose server-side
                    # cancellation on timeout, but the query still runs.
                    pass
            try:
                return self._execute(sql)
            finally:
                if remove_tag is not None:
                    try:
                        remove_tag(tag)
                    except Exception:
                        # Ancillary cleanup; never mask the primary result.
                        pass

        # Run on a dedicated single-worker executor rather than the shared
        # asyncio thread pool. pyspark Connect stores tag state per-thread
        # (ThreadLocal), so reusing a worker thread that was mid-query when
        # we timed out could leak tags or other session state into the next
        # query. A dedicated executor isolates this query's thread entirely
        # — on timeout we call shutdown(wait=False) so the stuck thread is
        # not recycled, and it exits naturally once the gRPC call returns
        # (typically via the interruptTag below).
        import concurrent.futures

        executor = concurrent.futures.ThreadPoolExecutor(
            max_workers=1, thread_name_prefix="spark-query"
        )
        loop = asyncio.get_running_loop()
        try:
            future = loop.run_in_executor(executor, _exec)
            try:
                return await asyncio.wait_for(future, timeout=self._query_timeout)
            except TimeoutError:
                if interrupt_tag is not None:
                    try:
                        interrupt_tag(tag)
                    except Exception:
                        logger.warning("Failed to interrupt Spark query on timeout")
                msg = (
                    f"Query timed out after {self._query_timeout:.0f}s. "
                    "Try a simpler query or add filters to reduce the result set."
                )
                raise QueryTimeoutError(msg) from None
        finally:
            # wait=False: if the worker thread is still blocked on a gRPC
            # call, do not block shutdown. The thread will exit after the
            # call returns (and _exec's finally clears the tag). The key
            # guarantee is that this thread never serves another query.
            executor.shutdown(wait=False)


class CachingSqlRunner:
    """Wraps a SqlRunner with a byte-bounded LRU cache of SQL-result DataFrames.

    Keyed on normalized SQL text. Cache is cleared via `clear_cache()` on
    schema reload. Results larger than `max_bytes` are not cached.
    """

    def __init__(self, inner: SqlRunner, max_bytes: int = DEFAULT_SQL_CACHE_MAX_BYTES):
        self._inner = inner
        self._max_bytes = max(0, int(max_bytes))
        self._cache: OrderedDict[str, tuple[pd.DataFrame, int]] = OrderedDict()
        self._total_bytes = 0
        self._lock = asyncio.Lock()
        self.hits = 0
        self.misses = 0

    @staticmethod
    def _normalize(sql: str) -> str:
        collapsed = " ".join(sql.split())
        # Strip trailing semicolons plus any whitespace they were separated by.
        while collapsed.endswith(";") or collapsed.endswith(" "):
            collapsed = collapsed[:-1]
        return collapsed.lower()

    @staticmethod
    def _estimate_bytes(df: pd.DataFrame) -> int:
        try:
            return int(df.memory_usage(deep=True).sum())
        except Exception:
            return 0

    def clear_cache(self) -> None:
        self._cache.clear()
        self._total_bytes = 0

    @property
    def cache_bytes(self) -> int:
        return self._total_bytes

    @property
    def cache_entries(self) -> int:
        return len(self._cache)

    async def run_sql(self, sql: str) -> pd.DataFrame:
        if self._max_bytes == 0:
            return await self._inner.run_sql(sql)

        key = self._normalize(sql)
        async with self._lock:
            entry = self._cache.get(key)
            if entry is not None:
                self._cache.move_to_end(key)
                self.hits += 1
                logger.debug(f"[sql-cache] HIT ({len(entry[0])} rows, {entry[1]} bytes)")
                return entry[0].copy()

        # Miss: execute outside the lock to avoid serializing all queries.
        df = await self._inner.run_sql(sql)
        size = self._estimate_bytes(df)

        async with self._lock:
            self.misses += 1
            if size == 0 or size > self._max_bytes:
                logger.debug(f"[sql-cache] SKIP (size={size}, max={self._max_bytes})")
                return df
            # Overwrite any existing entry for this key.
            existing = self._cache.pop(key, None)
            if existing is not None:
                self._total_bytes -= existing[1]
            self._cache[key] = (df.copy(), size)
            self._total_bytes += size
            # Evict LRU entries until within budget.
            while self._total_bytes > self._max_bytes and self._cache:
                _, (_, evicted_size) = self._cache.popitem(last=False)
                self._total_bytes -= evicted_size
            logger.debug(
                f"[sql-cache] STORED ({size} bytes, total={self._total_bytes}, "
                f"entries={len(self._cache)})"
            )
        return df.copy()

    def close(self) -> None:
        self.clear_cache()
        close = getattr(self._inner, "close", None)
        if close is not None:
            close()

    async def __aenter__(self) -> "CachingSqlRunner":
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb) -> None:
        self.close()


@asynccontextmanager
async def uncached_read_only(runner: SqlRunner) -> AsyncGenerator[SqlRunner]:
    """Yield a runner for re-running queries from a session that may be imported.

    It bypasses the result cache. PostgreSQL gets its own read-only connection,
    because there a SELECT can call functions that write. DuckDB files are already
    open read-only; Flight SQL and Spark permissions are up to the server.
    """
    if isinstance(runner, CachingSqlRunner):
        runner = runner._inner
    if not isinstance(runner, PostgresRunner):
        yield runner
        return
    copy = await asyncio.to_thread(runner.read_only_copy)
    try:
        yield copy
    finally:
        copy.close()
