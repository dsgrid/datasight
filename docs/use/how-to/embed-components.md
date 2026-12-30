# Embed charts and tables in another application

datasight's charts, maps and tables are available as custom elements, so a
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
attribute `html`.

## Match your colors and fonts

The styles of the page and of the elements do not affect each other. To change
how the elements look, set CSS variables on them:

```css
datasight-chart,
datasight-table {
  --surface: #ffffff;      /* background */
  --text: #1a1a1a;
  --text-secondary: #5a6370;
  --border: #e2e0db;
  --bg: #f5f3ee;           /* the filter field */
  --navy: #023d60;         /* table header, in the light theme */
  --navy-hover: #034b75;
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
