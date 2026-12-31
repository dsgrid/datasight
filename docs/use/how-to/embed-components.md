# Embed charts and tables in another application

datasight's charts, maps, tables and dashboards are available as custom elements, so a
web application of your own can show them on its pages. They work with any
framework, or none, and need no datasight server: your application supplies
the data.

## Add the script

Download `datasight-embed-VERSION.tar.gz` from a
[release](https://github.com/dsgrid/datasight/releases), or build it:

```bash
cd frontend
npm ci
npm run build:embed    # writes dist-embed/
```

Serve all of its files from your application, at any path, and load the script:

```html
<script type="module" src="/vendor/datasight/datasight-embed.js"></script>
```

Serve it from the same origin as the page, because the map uses a web worker.
Plotly and the map libraries load when the first chart or map is shown. Nothing
is requested from other servers.

## Show a chart or a map

```html
<datasight-chart style="height: 400px"></datasight-chart>
<script>
  document.querySelector("datasight-chart").spec = {
    data: [{ type: "bar", x: ["wind", "solar"], y: [120, 80] }],
    layout: { title: { text: "Net generation (MWh)" } },
  };
</script>
```

Give the element a height, at least 300 pixels. `spec` is one of these, with its data:

- a [Plotly](https://plotly.com/javascript/) figure, with `data` and `layout`;
- a map with `kind: "deck"`. Each layer has the settings in
  [Create maps](create-maps.md#how-it-works), its columns in `data`, and the
  number of rows in `length`:

```json
{
  "kind": "deck",
  "layers": [
    {
      "type": "scatter", "lat": "lat", "lon": "lon", "color": "fuel",
      "data": {"lat": [40.1, 35.2], "lon": [-100.3, -110.4], "fuel": ["wind", "solar"]},
      "length": 2,
      "palette": {"wind": "#17becf", "solar": "#edc948"}
    }
  ]
}
```

For a color column with numbers, give the range as `domain`, such as `[0, 500]`,
in place of `palette`.

A page that is rendered on a server can put the spec into the attribute `spec`,
as JSON with its quotes escaped. Setting `spec` again draws the new one.

## Show a table

```html
<datasight-table filename="generation"></datasight-table>
<script>
  document.querySelector("datasight-table").html = `
    <table>
      <thead><tr><th data-col="0">fuel<span class="sort-arrow"></span></th></tr></thead>
      <tbody><tr><td>wind</td></tr><tr><td>solar</td></tr></tbody>
    </table>`;
</script>
```

The element adds sorting, a filter, pages of 25 rows and a CSV download, whose
name is `filename`. A column can be sorted if its header has `data-col`, the
number of the column from 0. The HTML is sanitized. It can also be in the
attribute `html`. With the attribute `no-csv`, the download is left out.

## Show a dashboard

`<datasight-dashboard>` is the dashboard of datasight: cards to arrange, notes, sections and
filters. Your page keeps it and runs its queries, as the property `host` says:

```js
const dashboard = document.querySelector("datasight-dashboard");
dashboard.host = {
  // Called after each change
  save: async (data) => { /* store data */ },
  clear: async () => { /* optional: delete it. Without this, an empty one is saved */ },
  // Run the SQL of a card, with filters on the columns of its result
  runCard: async (item, filters) => ({
    ok: true,
    plotly_spec: figure,         // of a chart or map, with its data; `html` for a table
    meta: { columns: ["fuel", "mwh"], row_count: 2 },  // or { error: "..." }
  }),
  // Optional: values to choose from in the filter field
  filterValues: async (column, data, allowedColumns) => ({ ok: true, values: [] }),
  // Optional: the dashboard as HTML. Without it, there is no button for it.
  export: async (data) => dashboardPage(data, script),
};
dashboard.data = {
  title: "Generation",
  columns: 2,                    // 0 for as many as fit
  items: [
    { id: 1, type: "chart", title: "By fuel", sql: "SELECT ...", plotly_spec: template },
    { id: 2, type: "note", markdown: "Net generation, without pumping" },
  ],
};
```

`type` is `chart`, `table`, `note` or `section`. A card with `sql` that has neither
`render_plotly_spec` (a figure or map with its data) nor `html` runs when the dashboard opens, so
you can leave both out of what you store. Other fields of a card stay as they are, and `runCard`
gets them.

**Without a `host`, the dashboard can only be read.** A page can have one dashboard.

## Export a dashboard as one file

`dashboardPage` makes an HTML file that opens without a server or the internet:

```js
import { dashboardPage } from "/vendor/datasight/datasight-embed.js";
const script = await (await fetch("/vendor/datasight/datasight-page.js")).text();
const html = dashboardPage(data, script, "datasight-dashboard { --teal: #0b5e90 }");
```

The third argument is CSS, and is optional. Each file has about 8 MB of scripts, for charts and maps.

## Match your colors and fonts

The styles of the page and of the elements do not affect each other. To change
how the elements look, set CSS variables on them:

```css
datasight-chart,
datasight-table,
datasight-dashboard {
  --surface: #ffffff;      /* background */
  --text: #1a1a1a;
  --text-secondary: #5a6370;
  --border: #e2e0db;
  --bg: #f5f3ee;           /* the filter field */
  --table-header: #023d60;
  --table-header-hover: #034b75;
  --cream: #e7e1cf;        /* text of the table header */
  --teal: #15a8a8;         /* focus and hover */
  --radius: 12px;
  --font-family-sans: "Space Grotesk", sans-serif;
  --font-family-mono: "JetBrains Mono", monospace;
  --chart-font: "Space Grotesk", sans-serif;
}
```

The elements load no fonts. They use what the page has.

For the dark theme, set `data-theme="dark"` on the `<html>` element. The elements
follow it when it changes.
