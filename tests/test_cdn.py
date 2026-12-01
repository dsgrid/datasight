"""Exported pages load third-party code only at exact, hash-checked versions."""

import re
from pathlib import Path

import pytest

from datasight import cdn, templating
from datasight.chart import build_chart_html
from datasight.export import (
    export_dashboard_html,
    export_session_html,
    export_session_interactive,
)

URLS = [v for k, v in vars(cdn).items() if k.endswith(("_CDN", "_CSS"))]
MAP = {"kind": "deck", "layers": []}


@pytest.mark.parametrize("url", URLS)
def test_cdn_urls_name_an_exact_version(url):
    assert re.search(r"[@/-]\d+\.\d+\.\d+([/.]|$)", url)


@pytest.mark.parametrize("path", sorted(templating._TEMPLATES_DIR.glob("*.mustache")), ids=str)
def test_templates_load_scripts_and_styles_only_through_cdn_tag(path: Path):
    text = path.read_text(encoding="utf-8")
    assert not re.search(r"<script[^>]*\ssrc=", text)
    # Google Fonts varies its stylesheet by browser, so it can't have a hash.
    links = re.findall(r"<link[^>]*rel=\"stylesheet\"[^>]*>", text)
    assert all("fonts.googleapis.com" in link for link in links)


async def test_every_script_and_style_in_an_export_is_hash_checked(tmp_path, monkeypatch):
    for name in ("renderDeckMap.js", "interactiveSession.js"):
        (tmp_path / name).write_text("/* built */")
    monkeypatch.setattr(templating, "_STATIC_ASSETS_DIR", tmp_path)

    async def run_sql(_sql):
        raise AssertionError

    chart = {"data": [], "layout": {}}
    for html in (
        build_chart_html(chart, "t"),
        build_chart_html(MAP, "t"),
        export_session_html([]),
        export_dashboard_html([{"type": "chart", "render_plotly_spec": chart}]),
        await export_session_interactive([], run_sql),
    ):
        tags = re.findall(r"<script[^>]*\ssrc=[^>]*>|<link[^>]*rel=\"stylesheet\"[^>]*>", html)
        tags = [tag for tag in tags if "fonts.googleapis.com" not in tag]
        assert tags
        assert all(re.search(r'integrity="sha384-[\w+/]{64}"', tag) for tag in tags)
        assert all('crossorigin="anonymous"' in tag for tag in tags)
