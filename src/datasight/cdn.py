"""Third-party files that exported pages load from CDNs.

Every URL names an exact version, so a page keeps loading the code it was made with.
Files loaded by a tag also have a hash, which the browser checks before using them.
To update one, change its URL and its hash together; the hash is the output of
``curl -sf URL | openssl dgst -sha384 -binary | base64``, and should match the same
file in the npm package.
"""

from __future__ import annotations

PLOTLY_CDN = "https://cdn.plot.ly/plotly-2.35.2.min.js"
MARKED_CDN = "https://cdn.jsdelivr.net/npm/marked@15.0.12/marked.min.js"
DOMPURIFY_CDN = "https://cdn.jsdelivr.net/npm/dompurify@3.5.0/dist/purify.min.js"
HLJS_CDN = "https://cdnjs.cloudflare.com/ajax/libs/highlight.js/11.9.0/highlight.min.js"
HLJS_SQL_CDN = "https://cdnjs.cloudflare.com/ajax/libs/highlight.js/11.9.0/languages/sql.min.js"
HLJS_CSS = "https://cdnjs.cloudflare.com/ajax/libs/highlight.js/11.9.0/styles/github.min.css"
DECK_CDN = "https://cdn.jsdelivr.net/npm/deck.gl@9.4.1/dist.min.js"
MAPLIBRE_CSS = "https://cdn.jsdelivr.net/npm/maplibre-gl@6.17.0/dist/maplibre-gl.css"

# Loaded with import(), which can't check a hash in all browsers.
MAPLIBRE_CDN = "https://cdn.jsdelivr.net/npm/maplibre-gl@6.17.0/dist/maplibre-gl.mjs"
DUCKDB_WASM_CDN = "https://cdn.jsdelivr.net/npm/@duckdb/duckdb-wasm@1.32.0/+esm"

_SHA384 = {
    PLOTLY_CDN: "cCVCZkAjYNxaYKbM8lsArLznDF/SvMFr1jcZrvOpSTCa0W40ZAdLzHCEulnUa5i7",
    MARKED_CDN: "948ahk4ZmxYVYOc+rxN1H2gM1EJ2Duhp7uHtZ4WSLkV4Vtx5MUqnV+l7u9B+jFv+",
    DOMPURIFY_CDN: "DOUwTXbuiiQxlONuue5N42674XXDfjIJ/LTPtJMZ2ZV1Ir4NRQ3OnM/yM505YQAc",
    HLJS_CDN: "F/bZzf7p3Joyp5psL90p/p89AZJsndkSoGwRpXcZhleCWhd8SnRuoYo4d0yirjJp",
    HLJS_SQL_CDN: "8q00eP+tyV9451aJYD5ML3ftuHKsGnDcezp7EXMEclDg1fZVSoj8O+3VyJTkXmWp",
    HLJS_CSS: "eFTL69TLRZTkNfYZOLM+G04821K1qZao/4QLJbet1pP4tcF+fdXq/9CdqAbWRl/L",
    DECK_CDN: "MgmfghaFhzRlOya+lTLbCWa1NESjFsHp55UTFgT7doYqkH8cvOGK/V8+5SyeryGb",
    MAPLIBRE_CSS: "S+OnE5M4U3Qc2nR0RgljGrVs06xqfRg8L7uFk/pOF5+sRuSDG4oKkqKZmFrx7w09",
}


def cdn_tag(url: str) -> str:
    """Return the HTML tag that loads a script or stylesheet and checks its hash."""
    check = f'integrity="sha384-{_SHA384[url]}" crossorigin="anonymous"'
    if url.endswith(".css"):
        return f'<link rel="stylesheet" href="{url}" {check}>'
    return f'<script src="{url}" {check}></script>'
