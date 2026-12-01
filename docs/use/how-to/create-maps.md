# Create maps

When your data has coordinates or geometry, datasight can draw it on an
interactive map with [deck.gl](https://deck.gl) and
[MapLibre](https://maplibre.org). Ask for one in plain English:

- "Map every solar plant, sized by generation"
- "Show where gas plants are concentrated"
- "Draw lines from each state's largest plant to its other plants"

A map can be pinned, saved as a report, filtered on a dashboard and exported,
like any other chart. The chart-type toolbar, clicking a mark to filter a
dashboard, and **Sync scales** work only on Plotly charts.

!!! note
    If your data has only state or country codes, datasight draws a
    [Plotly choropleth](create-visualizations.md#geographic-maps) instead.

## How it works

The AI calls the `visualize_map` tool with a list of layers. **Each layer has
its own SQL query**, so points, lines and areas fit on one map. Layer queries
go through the same validation, confirmation and logging as any other query.

Every layer setting other than `type`, `sql` and `extruded` names a column of
that layer's result:

| Layer | What it draws | Required columns | Optional |
|---|---|---|---|
| `scatter` | One circle per row | `lat`, `lon` | `radius`, `color` |
| `line` | One straight segment per row | `source`, `target` | `color` |
| `arc` | One raised arc per row, for flows | `source`, `target` | `color` |
| `hexagon` | Density of points in hexagonal bins | `lat`, `lon` | `weight`, `extruded` |
| `geojson` | One shape per row | `geometry` | `fill` |

- `source` and `target` are `[longitude, latitude]` pairs of columns.
- `geometry` holds GeoJSON text. See [Areas](#areas) for how to get it.
- A **text** color column gets one color per category, matching the colors of
  the other charts. A **numeric** color column gets a continuous scale.
- The area of a circle grows with the size of its `radius` value, from a small
  minimum so that zero stays visible. Negative values use their absolute value.
- `weight` is summed in each hexagon; without it, points are counted.
- `tooltip`, available on every layer but `hexagon`, lists the columns shown
  on hover.
- `view` sets the starting camera (`lat`, `lon`, `zoom`, `pitch`). Without it
  the map fits the data.

Rows without valid coordinates are not drawn. A map can have at most 5 layers
and 200,000 rows per layer; past that the AI is asked to aggregate.

## Examples

These use the demo dataset from `datasight demo eia-generation`.

### Points colored by category and sized by value

```json
{
  "title": "Renewable generation by plant",
  "layers": [
    {
      "type": "scatter",
      "sql": "SELECT p.plant_name_eia, p.latitude, p.longitude, g.energy_source_code, SUM(g.net_generation_mwh) AS mwh FROM plants p JOIN generation_fuel g USING (plant_id_eia) WHERE g.energy_source_code IN ('SUN', 'WND') GROUP BY ALL HAVING SUM(g.net_generation_mwh) > 0",
      "lat": "latitude",
      "lon": "longitude",
      "radius": "mwh",
      "color": "energy_source_code",
      "tooltip": ["plant_name_eia", "energy_source_code", "mwh"]
    }
  ]
}
```

### Lines

```json
{
  "title": "Iowa plants and the state's largest generator",
  "layers": [
    {
      "type": "line",
      "sql": "WITH totals AS (SELECT p.plant_id_eia, p.plant_name_eia, p.latitude, p.longitude, SUM(g.net_generation_mwh) AS mwh FROM plants p JOIN generation_fuel g USING (plant_id_eia) WHERE p.state = 'IA' GROUP BY ALL), hub AS (SELECT latitude AS hub_lat, longitude AS hub_lon FROM totals ORDER BY mwh DESC NULLS LAST LIMIT 1) SELECT t.*, hub.* FROM totals t CROSS JOIN hub",
      "source": ["hub_lon", "hub_lat"],
      "target": ["longitude", "latitude"],
      "color": "mwh",
      "tooltip": ["plant_name_eia", "mwh"]
    }
  ]
}
```

### Hexagon density

```json
{
  "title": "Where natural gas generation is concentrated",
  "layers": [
    {
      "type": "hexagon",
      "sql": "SELECT p.latitude, p.longitude, SUM(g.net_generation_mwh) AS mwh FROM plants p JOIN generation_fuel g USING (plant_id_eia) WHERE g.energy_source_code = 'NG' AND p.state NOT IN ('AK', 'HI') GROUP BY ALL",
      "lat": "latitude",
      "lon": "longitude",
      "weight": "mwh",
      "extruded": true
    }
  ]
}
```

### Areas

This example builds one-degree grid cells as GeoJSON, colored by generation:

```json
{
  "title": "Generation by one-degree grid cell",
  "layers": [
    {
      "type": "geojson",
      "sql": "WITH cells AS (SELECT FLOOR(p.longitude)::INT AS x, FLOOR(p.latitude)::INT AS y, SUM(g.net_generation_mwh) AS mwh FROM plants p JOIN generation_fuel g USING (plant_id_eia) WHERE p.latitude IS NOT NULL AND p.longitude IS NOT NULL GROUP BY ALL) SELECT {'type': 'Polygon', 'coordinates': [[[x, y], [x + 1, y], [x + 1, y + 1], [x, y + 1], [x, y]]]}::JSON::VARCHAR AS geometry, mwh FROM cells",
      "geometry": "geometry",
      "fill": "mwh",
      "tooltip": ["mwh"]
    }
  ]
}
```

To draw real boundaries, store them in a geometry column and convert them in the
layer's query, for example
`SELECT name, ST_AsGeoJSON(geom) AS geometry FROM counties`. Coordinates must be
longitude and latitude in degrees (WGS 84).

!!! note "DuckDB's spatial extension"
    In DuckDB projects and explore sessions, datasight loads DuckDB's `spatial`
    extension the first time a query uses one of its functions, such as
    `ST_AsGeoJSON`. If it isn't installed, datasight downloads it from
    extensions.duckdb.org, once per machine and DuckDB version.

    With PostgreSQL, `ST_AsGeoJSON` needs PostGIS. With Flight SQL, the server must
    provide it.

## Backdrop and privacy

By default, maps are drawn on coastlines, country borders and state or province
borders that ship with datasight. **Viewing a map in the app makes no requests to
map services.** The outlines are from [Natural Earth](https://www.naturalearthdata.com/)
and are accurate to a few kilometers, so they give orientation, not precise
boundaries.

For roads and place names, turn on **Settings > Query Behavior > Street Basemap**, or
set `STREET_BASEMAP=true` in `.env`. Maps are then drawn on a street map from
[CARTO](https://carto.com/basemaps).

!!! warning "The street map reveals your data's location"
    The browser asks CARTO for the tiles in view. Maps open zoomed to fit the data, so
    CARTO, and anyone who can see the traffic, learns roughly where your data is,
    along with the viewer's IP address. A map of a single site can give its location
    to within a few kilometers, and closer if you zoom in. The rows themselves
    aren't sent. Leave it off for sensitive locations.

The setting also applies to exports, at the time of export: an exported street map
makes these requests from every recipient's browser.

If the street map can't be reached, the outlines are drawn and a short notice is shown.

## Exporting

HTML session and dashboard exports include the interactive map. They load
deck.gl and MapLibre from a CDN, so viewing them needs internet access. Those
requests don't include your data or its location. Python
script exports contain each layer's SQL but don't draw the map. `datasight ask
--chart-format` supports `html` and `json` for maps, not `png`.
