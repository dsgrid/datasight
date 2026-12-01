"""
Plotly chart renderer.

Builds a self-contained HTML page that renders a Plotly.js chart or a
deck.gl map inside an iframe, with light/dark theme support.
"""

from __future__ import annotations

from typing import Any

from datasight.templating import inline_frontend_script, json_for_script, render_template

PLOTLY_CDN = "https://cdn.plot.ly/plotly-2.35.2.min.js"
DECK_CDN = "https://cdn.jsdelivr.net/npm/deck.gl@9.4.1/dist.min.js"
MAPLIBRE_CDN = "https://cdn.jsdelivr.net/npm/maplibre-gl@6.17.0/dist/maplibre-gl.mjs"
MAPLIBRE_CSS = "https://cdn.jsdelivr.net/npm/maplibre-gl@6.17.0/dist/maplibre-gl.css"


def is_deck_spec(spec: Any) -> bool:
    """Return whether a stored chart spec is a deck.gl map rather than a Plotly chart."""
    return isinstance(spec, dict) and spec.get("kind") == "deck"


def item_queries(item: dict[str, Any]) -> list[str]:
    """Return the queries behind a dashboard card: one, or one per map layer."""
    spec = item.get("plotly_spec")
    if isinstance(spec, dict) and is_deck_spec(spec):
        sources = [layer for layer in spec.get("layers") or [] if isinstance(layer, dict)]
    else:
        sources = [item]
    queries = [str(source.get("sql") or "").strip().rstrip(";") for source in sources]
    return [sql for sql in queries if sql]


def build_chart_html(
    chart_dict: dict[str, Any], title: str, *, street_basemap: bool = False
) -> str:
    """Build a self-contained HTML page that renders a Plotly chart or a map.

    Parameters
    ----------
    chart_dict:
        Plotly chart specification with 'data' and optional 'layout' keys, or a
        resolved map spec (``{"kind": "deck", ...}``).
    title:
        Chart title (used for default layout title).
    street_basemap:
        Draw maps on CARTO's street map, which tells CARTO the area shown.

    Returns
    -------
    Complete HTML string that can be rendered in an iframe.
    """
    if is_deck_spec(chart_dict):
        return render_template(
            "map",
            {
                "title": title,
                "deck_cdn": DECK_CDN,
                "maplibre_cdn": MAPLIBRE_CDN,
                "maplibre_css": MAPLIBRE_CSS,
                "map_renderer": inline_frontend_script("renderDeckMap.js"),
                "map_json": json_for_script(chart_dict),
                "street_basemap": json_for_script(street_basemap),
            },
        )
    return render_template(
        "chart",
        {
            "plotly_cdn": PLOTLY_CDN,
            "chart_json": json_for_script(chart_dict),
            "title": title,
        },
    )


# Backwards compatibility alias
_build_artifact_html = build_chart_html
