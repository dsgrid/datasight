# Create maps

When your data has coordinates or geometry, datasight can draw it on an
interactive map with [deck.gl](https://deck.gl) and
[MapLibre](https://maplibre.org). Ask for one in plain English:

- "Map every solar plant, sized by generation"
- "Show where gas plants are concentrated"
- "Draw lines from each state's largest plant to its other plants"

A map can be pinned, saved as a report, filtered on a dashboard and exported,
like any other chart.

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
- `geometry` holds GeoJSON text, for example from `ST_AsGeoJSON`.
- A **text** color column gets one color per category, matching the colors of
  the other charts. A **numeric** color column gets a continuous scale.
- The area of a circle is proportional to its `radius` column.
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

## Offline use

The basemap comes from CARTO's public servers. Without internet access, such
as on an HPC compute node, the layers are drawn on a plain background and a
short notice is shown.

## Exporting

HTML session and dashboard exports include the interactive map. They load
deck.gl and MapLibre from a CDN, so viewing them needs internet access. Python
script exports contain each layer's SQL but don't draw the map. `datasight ask
--chart-format` supports `html` and `json` for maps, not `png`.
