"""Tests for the interactive (DuckDB WASM) session export."""

import base64
import io
import json
import re
from decimal import Decimal
from pathlib import Path

import pandas as pd
import pytest
from click.testing import CliRunner

from datasight import export, templating
from datasight.agent import _stable_category_color, resolve_plotly_spec
from datasight.export import export_session_interactive
from datasight.runner import CachingSqlRunner, DuckDBRunner, uncached_read_only
from datasight.sql_validation import is_read_only_query

CASES = json.loads(
    (Path(__file__).parent / "fixtures" / "plotly_resolve_cases.json").read_text(encoding="utf-8")
)


@pytest.mark.parametrize("case", CASES, ids=[c["name"] for c in CASES])
def test_shared_plotly_resolve_cases(case):
    """The same cases run against the TypeScript port (resolve-plotly-spec.test.ts)."""
    assert resolve_plotly_spec(case["spec"], pd.DataFrame(case["columns"])) == case["expected"]
    for value, color in case["colors"].items():
        assert _stable_category_color(value) == color


@pytest.fixture(autouse=True)
def built_frontend(tmp_path, monkeypatch):
    assets = tmp_path / "assets"
    assets.mkdir()
    (assets / "interactiveSession.js").write_text("/* PAGE SCRIPT */")
    (assets / "renderDeckMap.js").write_text("/* RENDERER */")
    monkeypatch.setattr(templating, "_STATIC_ASSETS_DIR", assets)


@pytest.fixture
def runner(test_duckdb_path):
    runner = DuckDBRunner(test_duckdb_path)
    yield runner
    runner.close()


def turn(sql, *, spec=None, stored_spec=None, html="<table>stored</table>", error=None):
    tool = "visualize_data" if spec else "run_sql"
    tool_input = {"sql": sql, **({"plotly_spec": spec, "title": "My chart"} if spec else {})}
    result = (
        {"type": "chart", "html": "", "title": "My chart", "plotly_spec": stored_spec}
        if spec
        else {"type": "table", "html": html}
    )
    return [
        {"event": "user_message", "data": {"text": "a question"}},
        {"event": "tool_start", "data": {"tool": tool, "input": tool_input}},
        {"event": "tool_result", "data": result},
        {"event": "tool_done", "data": {"sql": sql, "formatted_sql": sql, "error": error}},
        {"event": "assistant_message", "data": {"text": "an answer"}},
    ]


def blobs(html):
    found = re.findall(
        r'<script type="application/octet-stream" id="(result_\d+)"[^>]*>([^<]*)</script>', html
    )
    return {name: pd.read_parquet(io.BytesIO(base64.b64decode(data))) for name, data in found}


def config(html):
    match = re.search(r'<script type="application/json" id="config">(.*?)</script>', html, re.S)
    assert match
    return json.loads(match.group(1))


async def test_embeds_full_rows_as_parquet(runner):
    sql = "SELECT i, 'row ' || i AS label FROM range(1000) t(i)"
    html = await export_session_interactive(turn(sql), runner.run_sql, title="My session")
    pd.testing.assert_frame_equal(blobs(html)["result_1"], await runner.run_sql(sql))
    assert "result_1" in html
    assert "/* PAGE SCRIPT */" in html
    assert "/* RENDERER */" not in html  # no maps in this session
    assert re.search(r"\d{4}-\d\d-\d\d \d\d:\d\d UTC", html)


async def test_chart_is_resolved_from_fresh_rows(runner):
    spec = {"data": [{"type": "bar", "x": "category", "y": "n"}]}
    stale = {"data": [{"type": "bar", "x": ["stale"], "y": [0]}]}
    html = await export_session_interactive(
        turn(
            "SELECT category, COUNT(*) AS n FROM products GROUP BY 1 ORDER BY 1",
            spec=spec,
            stored_spec=stale,
        ),
        runner.run_sql,
    )
    card = config(html)["cards"][0]
    assert card["input_spec"] == spec
    assert card["spec"]["data"][0]["x"] == ["electronics", "misc", "tools"]
    assert card["spec"]["layout"]["title"] == "My chart"
    assert card["colors"]["misc"] == _stable_category_color("misc")
    assert "stale" not in html


async def test_decimals_and_lists_are_drawn():
    async def run_sql(sql):
        return pd.DataFrame({"fuel": ["wind", "sun"], "mwh": [Decimal("1.5"), None]})

    spec = {"data": [{"type": "bar", "x": "fuel", "y": "mwh"}]}
    html = await export_session_interactive(turn("SELECT 1", spec=spec, stored_spec=spec), run_sql)
    assert config(html)["cards"][0]["spec"]["data"][0]["y"] == [1.5, None]


async def test_spec_that_is_not_json_keeps_the_table(runner):
    spec = {"data": [{"type": "bar", "x": "x", "y": "y"}]}
    sql = "SELECT 'a' AS x, 'nan'::DOUBLE AS n, ['nan'::DOUBLE] AS y"
    html = await export_session_interactive(turn(sql, spec=spec, stored_spec=spec), runner.run_sql)
    assert config(html)["cards"][0]["spec"] is None
    assert list(blobs(html)) == ["result_1"]
    assert "could not be drawn" in html


async def test_colors_cover_literal_numeric_and_many_names(runner):
    async def colors(sql, trace):
        spec = {"data": [trace]}
        html = await export_session_interactive(
            turn(sql, spec=spec, stored_spec=spec), runner.run_sql
        )
        return config(html)["cards"][0]["colors"]

    sql = "SELECT i, i::DOUBLE AS f, 'p' || i AS plant FROM range(600) t(i)"
    literal = await colors(sql, {"type": "scatter", "name": "Generation", "x": "i", "y": "i"})
    assert literal["Generation"] == _stable_category_color("Generation")
    numeric = await colors(sql, {"type": "scatter", "name": "f", "x": "i", "y": "i"})
    assert numeric["7"] == numeric["7.0"] == _stable_category_color("7.0")
    many = await colors(sql, {"type": "bar", "x": "plant", "y": "i"})
    assert many["p599"] == _stable_category_color("p599")


async def test_export_runner_bypasses_the_cache(runner):
    cached = CachingSqlRunner(runner)
    async with uncached_read_only(cached) as export_runner:
        assert export_runner is runner
    assert len(await runner.run_sql("SELECT 1")) == 1  # still open


async def test_map_layers_become_separate_results(runner):
    layer = {
        "type": "scatter",
        "sql": "SELECT 40.0 AS lat, -100.0 AS lon",
        "lat": "lat",
        "lon": "lon",
    }
    spec = {"kind": "deck", "view": None, "layers": [layer, {**layer, "type": "hexagon"}]}
    html = await export_session_interactive(
        turn("a;\n\nb", spec=spec, stored_spec=spec), runner.run_sql
    )
    assert list(blobs(html)) == ["result_1", "result_2"]
    assert config(html)["cards"][0]["spec"]["layers"][1]["data"] == {
        "lat": [40.0],
        "lon": [-100.0],
    }
    assert "/* RENDERER */" in html


@pytest.mark.parametrize(
    ("kwargs", "note"),
    [({"max_rows": 99}, "the limit is 99"), ({"max_embed_mb": 0.0001}, "MB limit")],
)
async def test_over_a_limit_falls_back_to_static(runner, kwargs, note):
    html = await export_session_interactive(
        turn("SELECT i, hash(i) AS h FROM range(100) t(i)"), runner.run_sql, **kwargs
    )
    assert blobs(html) == {}
    assert note in html
    assert "<table>stored</table>" in html


async def test_list_columns_are_embedded(runner):
    html = await export_session_interactive(turn("SELECT [1, 2] AS pair"), runner.run_sql)
    assert list(blobs(html)["result_1"]["pair"][0]) == [1, 2]


async def test_failed_query_stays_static_and_others_are_embedded(runner):
    events = turn("SELECT * FROM dropped_table") + turn("SELECT 1 AS x")
    html = await export_session_interactive(events, runner.run_sql)
    assert list(blobs(html)) == ["result_1"]
    assert "The query failed at export" in html
    assert "<table>stored</table>" in html


async def test_static_chart_fallback_uses_stored_spec(runner):
    spec = {"data": [{"type": "bar", "x": "a"}]}
    stored = {"data": [{"type": "bar", "x": ["kept"]}]}
    html = await export_session_interactive(
        turn("SELECT * FROM dropped_table", spec=spec, stored_spec=stored), runner.run_sql
    )
    assert "<iframe" in html
    assert "kept" in html


@pytest.mark.parametrize("error", [None, "it failed"])
async def test_never_reruns_writes_or_failed_queries(error):
    async def run_sql(sql):
        raise AssertionError("must not run: " + sql)

    sql = "SELECT 1" if error else "DELETE FROM plants"
    html = await export_session_interactive(turn(sql, error=error), run_sql)
    assert blobs(html) == {}


async def test_content_cannot_break_out_of_the_page(runner):
    sql = "SELECT '</script><img src=x onerror=alert(1)>' AS v"
    spec = {"data": [{"type": "bar", "x": "v"}]}
    events = turn(sql, spec=spec, stored_spec=spec)
    html = await export_session_interactive(events, runner.run_sql, title="</script><b>")
    assert "<img src=x" not in html
    assert "</script><b>" not in html


async def test_run_details_are_included(runner):
    provenance = {
        "model": "test-model",
        "warnings": ["careful"],
        "tools": [{"tool": "run_sql", "sql": "SELECT 1 AS x", "execution": {"row_count": 1}}],
    }
    events = turn("SELECT 1 AS x") + [{"event": "provenance", "data": provenance}]
    html = await export_session_interactive(events, runner.run_sql)
    assert "Run details" in html
    assert "test-model" in html
    assert "careful" in html
    without = await export_session_interactive(turn("SELECT 1 AS x"), runner.run_sql)
    assert "Run details" not in without


async def test_excluded_turns_are_not_run(runner):
    events = turn("SELECT 1 AS x") + turn("SELECT 2 AS x")
    html = await export_session_interactive(events, runner.run_sql, exclude_indices={0})
    assert list(blobs(html)["result_1"]["x"]) == [2]


async def test_requires_built_frontend(runner, tmp_path, monkeypatch):
    monkeypatch.setattr(templating, "_STATIC_ASSETS_DIR", tmp_path / "absent")
    with pytest.raises(FileNotFoundError, match="build-frontend"):
        await export_session_interactive(turn("SELECT 1"), runner.run_sql)


@pytest.mark.parametrize(
    ("sql", "dialect", "expected"),
    [
        ("SELECT 1", "duckdb", True),
        ("SELECT 1;", "duckdb", True),
        ("WITH a AS (SELECT 1 AS x) SELECT * FROM a UNION ALL SELECT 2", "postgres", True),
        ("(SELECT 1)", "duckdb", True),
        ("FROM plants", "duckdb", True),
        ("SELECT 1; DROP TABLE t", "postgres", False),
        ("DELETE FROM t", "sqlite", False),
        ("WITH d AS (DELETE FROM t RETURNING *) SELECT * FROM d", "postgres", False),
        ("WITH d AS (UPDATE t SET x = 1 RETURNING *) SELECT * FROM d", "postgres", False),
        ("WITH d AS (INSERT INTO t VALUES (1) RETURNING *) SELECT * FROM d", "postgres", False),
        ("SELECT * INTO copied FROM t", "postgres", False),
        ("CREATE TABLE t AS SELECT 1", "duckdb", False),
        ("COPY t TO 'x.csv'", "duckdb", False),
        ("ATTACH 'x.db'", "duckdb", False),
        ("PRAGMA writable_schema = 1", "sqlite", False),
        ("", "duckdb", False),
        ("not sql at all ((", "duckdb", False),
    ],
)
def test_is_read_only_query(sql, dialect, expected):
    assert is_read_only_query(sql, dialect) is expected


def test_cli_interactive_export(project_dir, monkeypatch):
    from datasight.cli import cli

    conversations = Path(project_dir) / ".datasight" / "conversations"
    conversations.mkdir(parents=True)
    (conversations / "s1.json").write_text(
        json.dumps({"title": "T", "events": turn("SELECT COUNT(*) AS n FROM orders")})
    )
    out = Path(project_dir) / "out.html"
    args = ["export", "s1", "--format", "interactive", "--project-dir", project_dir]
    result = CliRunner().invoke(cli, [*args, "-o", str(out)])
    assert result.exit_code == 0, result.output
    assert list(blobs(out.read_text())["result_1"]["n"]) == [10]


def test_web_interactive_export(project_dir, monkeypatch):
    from fastapi.testclient import TestClient

    import datasight.web.app as web_app

    monkeypatch.setattr(web_app, "add_recent_project", lambda project_path: None)
    try:
        with TestClient(web_app.app) as client:
            client.post("/api/projects/load", json={"path": project_dir})
            conversations = web_app._state.conversations
            assert conversations is not None
            conversations.get("s1")["events"] = turn("SELECT COUNT(*) AS n FROM orders")
            real = export.export_session_interactive

            async def spy(events, run_sql, **kwargs):
                # Nothing may close the connection, and no cached rows are used.
                assert web_app._state.state_lock.locked()
                assert not isinstance(run_sql.__self__, CachingSqlRunner)
                return await real(events, run_sql, **kwargs)

            monkeypatch.setattr(export, "export_session_interactive", spy)
            response = client.post("/api/export/s1", json={"format": "interactive"})
            assert not web_app._state.state_lock.locked()
    finally:
        web_app._state.clear_project()
    assert response.status_code == 200
    assert list(blobs(response.text)["result_1"]["n"]) == [10]
