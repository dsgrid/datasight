"""Tests for visualize_map and everything that stores or exports its result."""

import json
from decimal import Decimal

import pandas as pd
import pytest

from datasight import templating
from datasight.agent import (
    MAX_MAP_LAYERS,
    _stable_category_color,
    execute_tool,
    normalize_map_input,
    resolve_map_layer,
)
from datasight.chart import build_chart_html, item_queries
from datasight.cli import build_sql_script
from datasight.dashboard_template import collect_required_tables, _rewrite_sql_with_variables
from datasight.export import export_dashboard_html, export_session_html, export_session_python

POINTS_SQL = "SELECT 40.0 AS lat, -100.0 AS lon, 5 AS mw, 'wind' AS fuel"
SCATTER = {
    "type": "scatter",
    "sql": POINTS_SQL,
    "lat": "lat",
    "lon": "lon",
    "radius": "mw",
    "color": "fuel",
}


@pytest.fixture
def run_map(test_duckdb_path):
    from datasight.runner import DuckDBRunner

    runner = DuckDBRunner(test_duckdb_path)

    async def run(tool_input, **kwargs):
        return await execute_tool("visualize_map", tool_input, run_sql=runner.run_sql, **kwargs)

    yield run
    runner.close()


async def test_map_resolves_columns_and_palette(run_map):
    result = await run_map({"title": "Plants", "layers": [SCATTER]})
    spec = result.plotly_spec
    assert spec["kind"] == "deck"
    layer = spec["layers"][0]
    assert layer["data"] == {"lat": [40.0], "lon": [-100.0], "mw": [5], "fuel": ["wind"]}
    assert layer["length"] == 1
    assert layer["palette"] == {"wind": _stable_category_color("wind")}
    assert "1 rows" in result.result_text
    assert json.dumps(spec, allow_nan=False)


async def test_map_layers_have_their_own_sql(run_map):
    line = {
        "type": "line",
        "sql": "SELECT -100.0 AS x0, 40.0 AS y0, -90.0 AS x1, 41.0 AS y1;",
        "source": ["x0", "y0"],
        "target": ["x1", "y1"],
    }
    result = await run_map({"layers": [SCATTER, line]})
    assert [layer["type"] for layer in result.plotly_spec["layers"]] == ["scatter", "line"]
    assert result.meta["row_count"] == 2
    assert len(result.meta["layer_sql"]) == 2
    # Dashboard filters apply to every layer, and these layers share no column.
    assert result.meta["columns"] == []


@pytest.mark.parametrize(
    ("layer", "expected"),
    [
        ({**SCATTER, "color": "nope"}, "nope"),
        ({**SCATTER, "type": "heatmap"}, "Valid types"),
        ({"type": "scatter", "sql": POINTS_SQL, "lat": "lat"}, "needs 'lon'"),
        ({"type": "line", "sql": POINTS_SQL, "source": "lon", "target": ["lon", "lat"]}, "pair"),
        ({**SCATTER, "tooltip": "fuel"}, "tooltip"),
        ({**SCATTER, "sql": "SELECT * FROM missing_table"}, "missing_table"),
    ],
)
async def test_map_rejects_bad_layer(run_map, layer, expected):
    result = await run_map({"layers": [layer]})
    assert result.plotly_spec is None
    assert expected in result.result_text
    assert "Layer 1" in result.result_text
    assert result.meta["error"]


async def test_map_layer_cap_runs_no_sql():
    async def run_sql(sql):
        raise AssertionError("no SQL may run: " + sql)

    for layers in ([SCATTER] * (MAX_MAP_LAYERS + 1), [], ["text"], "not json"):
        result = await execute_tool("visualize_map", {"layers": layers}, run_sql=run_sql)
        assert result.plotly_spec is None
        assert "Map error" in result.result_text


def test_map_row_cap(monkeypatch):
    monkeypatch.setattr("datasight.agent.MAX_MAP_ROWS_PER_LAYER", 2)
    df = pd.DataFrame({"lat": [1, 2, 3], "lon": [1, 2, 3], "mw": 1, "fuel": "gas"})
    with pytest.raises(ValueError, match="Aggregate"):
        resolve_map_layer(SCATTER, df)


async def test_map_validates_every_layer_against_schema(run_map):
    bad = {**SCATTER, "sql": "SELECT lat, lon, mw, fuel FROM invented"}
    result = await run_map({"layers": [SCATTER, bad]}, schema_map={"products": {"id"}})
    assert result.plotly_spec is None
    assert "Layer 2: SQL validation error" in result.result_text
    assert result.meta["validation"]["status"] == "failed"


async def test_map_logs_each_layer_query(run_map):
    logged = []

    class Logger:
        def log(self, **kwargs):
            logged.append((kwargs["tool"], kwargs["sql"]))

    await run_map({"layers": [SCATTER, SCATTER]}, query_logger=Logger())
    assert logged == [("visualize_map", POINTS_SQL)] * 2


def test_numeric_color_gets_domain_including_decimals():
    df = pd.DataFrame(
        {"lat": [1, 2], "lon": [1, 2], "mw": [1, 2], "fuel": [Decimal("1.5"), Decimal("4")]}
    )
    layer = resolve_map_layer(SCATTER, df)
    assert layer["domain"] == [1.5, 4.0]
    assert "palette" not in layer


def test_boolean_palette_keys_match_javascript():
    df = pd.DataFrame({"lat": [1, 2], "lon": [1, 2], "mw": [1, 2], "fuel": [True, False]})
    assert set(resolve_map_layer(SCATTER, df)["palette"]) == {"true", "false"}


def test_normalize_map_input_is_idempotent_and_decodes_json():
    once = normalize_map_input({"title": "M", "layers": json.dumps([SCATTER])})
    assert once["sql"] == POINTS_SQL
    assert normalize_map_input(once) == once


# --- storage and exports ---------------------------------------------------


@pytest.fixture
async def deck_spec(run_map):
    return (await run_map({"title": "Plants", "layers": [SCATTER]})).plotly_spec


@pytest.fixture
def built_renderer(tmp_path, monkeypatch):
    (tmp_path / "renderDeckMap.js").write_text("/* RENDERER */ var s = '</script>';")
    monkeypatch.setattr(templating, "_STATIC_ASSETS_DIR", tmp_path)


def _events(spec):
    return [
        {"event": "user_message", "data": {"text": "where?"}},
        {
            "event": "tool_start",
            "data": {"tool": "visualize_map", "input": {"sql": "a;\n\nb", "plotly_spec": spec}},
        },
        {
            "event": "tool_result",
            "data": {"type": "chart", "html": "", "title": "Plants", "plotly_spec": spec},
        },
        {"event": "tool_done", "data": {"tool": "visualize_map", "sql": "a;\n\nb"}},
    ]


async def test_map_html_inlines_renderer_safely(deck_spec, built_renderer):
    html = build_chart_html(deck_spec, "Plants")
    assert "/* RENDERER */" in html
    assert "'<\\/script>'" in html
    assert '"kind": "deck"' in html


async def test_map_exports_use_the_street_map_only_if_asked(deck_spec, built_renderer):
    items = [{"type": "chart", "render_plotly_spec": deck_spec}]
    for export in (
        lambda **kw: build_chart_html(deck_spec, "Plants", **kw),
        lambda **kw: export_session_html(_events(deck_spec), **kw),
        lambda **kw: export_dashboard_html(items, **kw),
    ):
        assert "streetBasemap: false" in export()
        assert "streetBasemap: true" not in export()
        assert "streetBasemap: true" in export(street_basemap=True)


async def test_map_html_without_frontend_build(deck_spec, tmp_path, monkeypatch):
    monkeypatch.setattr(templating, "_STATIC_ASSETS_DIR", tmp_path / "absent")
    assert "Rebuild the datasight frontend" in build_chart_html(deck_spec, "Plants")


async def test_session_and_dashboard_exports_contain_map(deck_spec, built_renderer):
    for html in (
        export_session_html(_events(deck_spec)),
        export_dashboard_html([{"type": "chart", "render_plotly_spec": deck_spec}]),
    ):
        assert "/* RENDERER */" in html
        assert "datasightRenderDeckMap" in html


def test_dashboard_export_of_an_emptied_map_does_not_draw_the_template():
    template = {"kind": "deck", "layers": [{"type": "scatter", "sql": "SELECT 1"}]}
    html = export_dashboard_html(
        [{"type": "chart", "html": "", "render_plotly_spec": None, "plotly_spec": template}]
    )
    assert "No rows to display" in html
    assert "renderDeckMap" not in html


async def test_python_export_writes_layer_sql_not_chart(deck_spec):
    script = export_session_python(_events(deck_spec))
    compile(script, "export.py", "exec")
    assert "SQL_1_layer_1" in script
    assert POINTS_SQL in script
    assert "Maps are not reproduced in Python" in script
    assert "go.Figure(CHART" not in script
    assert "a;\n\nb" not in script


async def test_sql_script_materializes_each_layer(run_map):
    from types import SimpleNamespace

    result = await run_map({"layers": [SCATTER, SCATTER]})
    script = build_sql_script(SimpleNamespace(tool_results=[result]), "q", "duckdb")
    assert script.count("CREATE OR REPLACE TABLE") == 2


@pytest.mark.parametrize(
    ("sql", "dialect", "expected"),
    [
        ("SELECT ST_AsGeoJSON(geom) AS geometry FROM t", "duckdb", True),
        ("SELECT ST_AsGeoJSON(geom) AS geometry FROM t", "postgres", False),
        ("SELECT * FROM ST_Read('counties.shp')", "duckdb", True),
        ("SELECT * FROM t", "duckdb", False),
        ("SELECT 'ST_AsGeoJSON(geom)' AS s FROM t", "duckdb", False),
        ("SELECT 1 AS mwh -- not ST_AsGeoJSON(geom)", "duckdb", False),
        ("SELECT st_code FROM t", "duckdb", False),
    ],
)
def test_sql_script_loads_spatial_before_first_query(sql, dialect, expected):
    from types import SimpleNamespace

    result = SimpleNamespace(meta={"tool": "run_sql", "sql": sql})
    failed = SimpleNamespace(
        meta={"tool": "run_sql", "sql": "SELECT ST_X(g)", "error": "no ST_X(g)"}
    )
    question = "What does ST_AsGeoJSON(geom) return?"
    script = build_sql_script(SimpleNamespace(tool_results=[failed, result]), question, dialect)
    assert ("LOAD spatial;" in script) is expected
    if expected:
        assert script.index("LOAD spatial;") < script.index("-- Query 1")


def test_template_helpers_cover_map_layers():
    item = {
        "sql": "SELECT * FROM plants WHERE y = 2020;\n\nSELECT * FROM lines",
        "plotly_spec": {
            "kind": "deck",
            "layers": [
                {"sql": "SELECT * FROM plants WHERE y = 2020"},
                {"sql": "SELECT * FROM lines"},
            ],
        },
    }
    assert item_queries(item) == [layer["sql"] for layer in item["plotly_spec"]["layers"]]
    assert collect_required_tables([item]) == ["plants", "lines"]
    out = _rewrite_sql_with_variables([item], [{"name": "year", "default": "2020"}])[0]
    assert "{{year}}" in out["plotly_spec"]["layers"][0]["sql"]
