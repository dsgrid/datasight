"""DuckDB runner: concurrent queries, timeouts, and hosted-mode file access."""

import asyncio
import threading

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


async def test_timeout_interrupts_the_query(test_duckdb_path, monkeypatch):
    runner = DuckDBRunner(test_duckdb_path, query_timeout=0.3)
    finished = threading.Event()
    execute = runner._execute

    def tracked_execute(sql, cursor=None):
        try:
            return execute(sql, cursor)
        finally:
            finished.set()

    monkeypatch.setattr(runner, "_execute", tracked_execute)
    try:
        with pytest.raises(QueryTimeoutError):
            await runner.run_sql(SLOW_SQL)
        # The timed-out query's own thread stops, rather than running on.
        assert await asyncio.to_thread(finished.wait, 5)
    finally:
        runner.close()


async def test_cancellation_interrupts_the_query(test_duckdb_path, monkeypatch):
    runner = DuckDBRunner(test_duckdb_path)
    finished = threading.Event()
    execute = runner._execute

    def tracked_execute(sql, cursor=None):
        try:
            return execute(sql, cursor)
        finally:
            finished.set()

    monkeypatch.setattr(runner, "_execute", tracked_execute)
    try:
        task = asyncio.create_task(runner.run_sql(SLOW_SQL))
        await asyncio.sleep(0.3)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert await asyncio.to_thread(finished.wait, 5)
    finally:
        runner.close()


async def test_sqlite_runaway_query_does_not_block_the_next(tmp_path):
    runner = SQLiteRunner(str(tmp_path / "db.sqlite"), query_timeout=0.3)
    runaway = (
        "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r) SELECT max(n) FROM r"
    )
    try:
        with pytest.raises(QueryTimeoutError):
            await runner.run_sql(runaway)
        df = await runner.run_sql("SELECT 1 AS one")  # the runner's only thread is free
        assert int(df["one"].iloc[0]) == 1
    finally:
        runner.close()


def test_hosted_runners_can_share_a_database_file(test_duckdb_path, monkeypatch):
    monkeypatch.setenv("DATASIGHT_HOSTED", "1")
    first = DuckDBRunner(test_duckdb_path)
    second = DuckDBRunner(test_duckdb_path)  # same DuckDB instance, already locked
    first.close()
    second.close()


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


async def test_hosted_mode_opens_sqlite_read_only(tmp_path, monkeypatch):
    import sqlite3

    db_path = tmp_path / "project.sqlite"
    with sqlite3.connect(db_path) as conn:
        conn.execute("CREATE TABLE t AS SELECT 1 AS y")
    monkeypatch.setenv("DATASIGHT_HOSTED", "1")
    runner = SQLiteRunner(str(db_path))
    try:
        assert int((await runner.run_sql("SELECT y FROM t"))["y"].iloc[0]) == 1
        for sql in ("DROP TABLE t", "DELETE FROM t", "CREATE TABLE u (x)"):
            with pytest.raises(QueryError):
                await runner.run_sql(sql)
    finally:
        runner.close()


async def test_hosted_mode_refuses_writes_outside_allowed_dirs(tmp_path, monkeypatch):
    import duckdb

    db_path = tmp_path / "project.duckdb"
    duckdb.connect(str(db_path)).close()
    monkeypatch.setenv("DATASIGHT_HOSTED", "1")
    runner = DuckDBRunner(str(db_path))
    try:
        with pytest.raises(QueryError):
            await runner.run_sql(f"COPY (SELECT 1) TO '{tmp_path / 'out.csv'}'")
    finally:
        runner.close()
    assert not (tmp_path / "out.csv").exists()


def test_allowed_dirs_keep_s3_prefixes(tmp_path, monkeypatch):
    import os

    from datasight.runner import allowed_duckdb_dirs

    monkeypatch.setenv(
        "DATASIGHT_DUCKDB_ALLOWED_DIRS",
        os.pathsep.join(["s3://bucket/data", str(tmp_path), "s3://other/x/"]),
    )
    assert allowed_duckdb_dirs() == [
        "s3://bucket/data/",
        str(tmp_path.resolve()) + os.sep,
        "s3://other/x/",
    ]
