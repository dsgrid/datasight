"""DuckDB runner: concurrent queries, timeouts, and hosted-mode file access."""

import asyncio
import time

import pytest

from datasight.exceptions import QueryError, QueryTimeoutError
from datasight.runner import DuckDBRunner, SQLiteRunner

SLOW_SQL = "SELECT count(*) FROM range(100000000000) a, range(10) b"


async def test_concurrent_queries_each_get_their_own_cursor(test_duckdb_path):
    runner = DuckDBRunner(test_duckdb_path)
    try:
        results = await asyncio.gather(
            *(runner.run_sql(f"SELECT count(*) + {i} AS n FROM orders") for i in range(20))
        )
        assert [int(df["n"].iloc[0]) for df in results] == [10 + i for i in range(20)]
    finally:
        runner.close()


async def test_timeout_interrupts_the_query(test_duckdb_path):
    runner = DuckDBRunner(test_duckdb_path, query_timeout=0.3)
    try:
        start = time.perf_counter()
        with pytest.raises(QueryTimeoutError):
            await runner.run_sql(SLOW_SQL)
        # Interrupted, the query releases its thread: the next one runs promptly.
        df = await runner.run_sql("SELECT 1 AS ok")
        assert int(df["ok"].iloc[0]) == 1
        assert time.perf_counter() - start < 5
    finally:
        runner.close()


async def test_operator_limits_apply(test_duckdb_path, monkeypatch):
    monkeypatch.setenv("DUCKDB_THREADS", "2")
    runner = DuckDBRunner(test_duckdb_path)
    try:
        df = await runner.run_sql("SELECT current_setting('threads') AS t")
        assert int(df["t"].iloc[0]) == 2
    finally:
        runner.close()


async def test_hosted_mode_limits_file_access(tmp_path, monkeypatch):
    import duckdb

    data = tmp_path / "data"
    data.mkdir()
    db_path = tmp_path / "project.duckdb"
    conn = duckdb.connect(str(db_path))
    conn.execute(f"COPY (SELECT 42 AS x) TO '{data / 'x.parquet'}'")
    conn.execute(f"CREATE VIEW v AS SELECT * FROM read_parquet('{data / 'x.parquet'}')")
    conn.execute("CREATE TABLE t AS SELECT 1 AS y")
    conn.close()
    (tmp_path / ".env").write_text("ANTHROPIC_API_KEY=secret\n", encoding="utf-8")

    monkeypatch.setenv("DATASIGHT_HOSTED", "1")
    monkeypatch.setenv("DATASIGHT_DUCKDB_ALLOWED_DIRS", str(data))
    runner = DuckDBRunner(str(db_path))
    try:
        assert int((await runner.run_sql("SELECT y FROM t"))["y"].iloc[0]) == 1
        assert int((await runner.run_sql("SELECT x FROM v"))["x"].iloc[0]) == 42
        for sql in (
            f"SELECT * FROM read_text('{tmp_path / '.env'}')",
            "SELECT * FROM read_text('/etc/hosts')",
            "SET enable_external_access = true",
            "SET allowed_directories = ['/']",
        ):
            with pytest.raises(QueryError):
                await runner.run_sql(sql)
    finally:
        runner.close()


async def test_hosted_mode_refuses_sqlite_attach(tmp_path, monkeypatch):
    import sqlite3

    db_path = tmp_path / "project.sqlite"
    sqlite3.connect(db_path).close()
    monkeypatch.setenv("DATASIGHT_HOSTED", "1")
    runner = SQLiteRunner(str(db_path))
    try:
        with pytest.raises(QueryError):
            await runner.run_sql(f"ATTACH DATABASE '{tmp_path / 'other.sqlite'}' AS other")
    finally:
        runner.close()
