/**
 * Page script of the interactive session export
 * (src/datasight/templates/html/export_interactive.mustache).
 *
 * DuckDB WASM starts on the first query, so opening the file costs nothing.
 */
import {
  missingColumns,
  resolvePlotlySpec,
  type Columns,
  type PlotlySpec,
} from "../lib/export/resolvePlotlySpec";
import type { DeckLayerSpec, DeckMapLibs, DeckSpec, MapOptions } from "../lib/map/renderDeckMap";

interface Card {
  id: number;
  /** Result numbers: one, or one per map layer. */
  results: number[];
  input_spec: PlotlySpec | DeckSpec | null;
  spec: PlotlySpec | DeckSpec | null;
  colors: Record<string, string>;
  /** A map as last drawn, after the viewer's queries. */
  drawn?: DeckSpec;
}
interface Config {
  cards: Card[];
  results: string[];
  duckdb_url: string;
  maplibre_url: string;
  street_basemap: boolean;
}
interface Connection {
  query(sql: string): Promise<{ toArray(): { toJSON(): Record<string, unknown> }[] }>;
}
type Row = Record<string, unknown>;

declare const Plotly: {
  react(el: HTMLElement, data: unknown[], layout: unknown, config: unknown): Promise<void>;
};
const page = globalThis as unknown as {
  deck?: DeckMapLibs;
  datasightRenderDeckMap?: (
    el: HTMLElement,
    spec: DeckSpec,
    theme: string,
    libs: DeckMapLibs,
    options: MapOptions,
  ) => () => void;
};

const config = JSON.parse(document.getElementById("config")!.textContent!) as Config;
const PAGE_SIZE = 100;
const MAX_CHART_ROWS = 200_000;

// --- DuckDB -----------------------------------------------------------------

let connection: Promise<Connection> | null = null;

function getDuck(): Promise<Connection> {
  connection ??= startDuck().catch((error) => {
    connection = null; // allow a retry, for example once back online
    throw new Error(`Could not start the query engine. Internet access is required. (${error})`);
  });
  return connection;
}

async function startDuck(): Promise<Connection> {
  const duckdb = await import(/* @vite-ignore */ config.duckdb_url);
  const bundle = await duckdb.selectBundle(duckdb.getJsDelivrBundles());
  // Browsers refuse a cross-origin worker script, but a blob may import one.
  const workerUrl = URL.createObjectURL(
    new Blob([`importScripts(${JSON.stringify(bundle.mainWorker)});`], { type: "text/javascript" }),
  );
  const db = new duckdb.AsyncDuckDB(new duckdb.VoidLogger(), new Worker(workerUrl));
  await db.instantiate(bundle.mainModule, bundle.pthreadWorker);
  URL.revokeObjectURL(workerUrl);
  const conn = (await db.connect()) as Connection;
  for (const name of config.results) {
    const binary = atob(document.getElementById(name)!.textContent!.trim());
    const bytes = new Uint8Array(binary.length);
    for (let i = 0; i < binary.length; i++) bytes[i] = binary.charCodeAt(i);
    await db.registerFileBuffer(`${name}.parquet`, bytes);
    await conn.query(`CREATE VIEW ${name} AS SELECT * FROM '${name}.parquet'`);
  }
  return conn;
}

async function rows(sql: string): Promise<Row[]> {
  return (await (await getDuck()).query(sql)).toArray().map((row) => row.toJSON());
}

function quoteId(name: string): string {
  return `"${name.replaceAll('"', '""')}"`;
}

/**
 * A SELECT expression that returns the column as a plain JSON-like value.
 * Charts need numbers; tables show big integers and decimals exactly, as text.
 */
function plainColumn(name: string, type: string, use: "chart" | "table"): string {
  const id = quoteId(name);
  if (/^(TINYINT|SMALLINT|INTEGER|UTINYINT|USMALLINT|UINTEGER|FLOAT|DOUBLE|BOOLEAN|VARCHAR)$/.test(type)) {
    return id;
  }
  if (use === "chart" && /^(U?BIGINT|U?HUGEINT|DECIMAL\([^)]*\))$/.test(type)) {
    return `${id}::DOUBLE AS ${id}`;
  }
  // Same text as the server sends for dates.
  if (/^(DATE|TIMESTAMP(_S|_MS|_NS)?)$/.test(type)) {
    return `strftime(${id}::TIMESTAMP, '%Y-%m-%dT%H:%M:%S') AS ${id}`;
  }
  return `${id}::VARCHAR AS ${id}`;
}

interface Table {
  name: string;
  columns: { name: string; type: string }[];
  count: number;
}

/** Run the viewer's query into a temporary table, which then backs the table and chart. */
async function materialize(name: string, sql: string): Promise<Table> {
  const body = sql.trim().replace(/;+\s*$/, "");
  if (!body) throw new Error("Enter a query.");
  const conn = await getDuck();
  // The newline ends a trailing line comment in the viewer's query.
  await conn.query(`CREATE OR REPLACE TEMP TABLE ${name} AS ${body}\n`);
  const columns = (await rows(`DESCRIBE ${name}`)).map((r) => ({
    name: String(r.column_name),
    type: String(r.column_type),
  }));
  const [{ n }] = await rows(`SELECT count(*)::DOUBLE AS n FROM ${name}`);
  return { name, columns, count: Number(n) };
}

async function fetchColumns(table: Table): Promise<Columns> {
  const select = table.columns.map((c) => plainColumn(c.name, c.type, "chart")).join(", ");
  const data = await rows(`SELECT ${select} FROM ${table.name}`);
  return Object.fromEntries(table.columns.map((c) => [c.name, data.map((r) => r[c.name] ?? null)]));
}

// --- Tables -----------------------------------------------------------------

function make<K extends keyof HTMLElementTagNameMap>(
  tag: K,
  text = "",
  className = "",
): HTMLElementTagNameMap[K] {
  const el = document.createElement(tag);
  el.textContent = text; // values are data: never innerHTML
  if (className) el.className = className;
  return el;
}

/** A table over all rows of `table`: sorting, filtering and paging run in DuckDB. */
async function showTable(container: HTMLElement, table: Table): Promise<void> {
  let sort: { column: string; descending: boolean } | null = null;
  let offset = 0;
  let request = 0;

  const toolbar = make("div", "", "grid-toolbar");
  const filter = make("input");
  filter.type = "search";
  filter.placeholder = "Filter all rows...";
  filter.setAttribute("aria-label", "Filter all rows");
  const status = make("span", "", "grid-status");
  const previous = make("button", "‹ Previous");
  const next = make("button", "Next ›");
  toolbar.append(filter, status, previous, next);
  const scroller = make("div", "", "grid-scroll");
  const grid = make("table");
  scroller.append(grid);
  const error = make("div", "", "error");

  const refresh = async (): Promise<void> => {
    const current = ++request;
    try {
      const needle = filter.value.trim().replaceAll("'", "''");
      const where = needle
        ? ` WHERE ${table.columns
            .map((c) => `contains(lower(${quoteId(c.name)}::VARCHAR), lower('${needle}'))`)
            .join(" OR ")}`
        : "";
      const order = sort
        ? ` ORDER BY ${quoteId(sort.column)} ${sort.descending ? "DESC" : "ASC"} NULLS LAST`
        : "";
      const select = table.columns.map((c) => plainColumn(c.name, c.type, "table")).join(", ");
      // Sort the real values first: the plain ones may be text.
      const data = await rows(
        `SELECT ${select} FROM (SELECT * FROM ${table.name}${where}${order} LIMIT ${PAGE_SIZE} OFFSET ${offset})`,
      );
      const total = where
        ? Number((await rows(`SELECT count(*)::DOUBLE AS n FROM ${table.name}${where}`))[0].n)
        : table.count;
      if (current !== request) return; // a newer request has started

      const header = make("tr");
      for (const column of table.columns) {
        const cell = make("th");
        const arrow = sort?.column === column.name ? (sort.descending ? " ▼" : " ▲") : "";
        const button = make("button", column.name + arrow);
        button.onclick = () => {
          sort = {
            column: column.name,
            descending: sort?.column === column.name && !sort.descending,
          };
          offset = 0;
          void refresh();
        };
        cell.append(button);
        header.append(cell);
      }
      const head = make("thead");
      head.append(header);
      const body = make("tbody");
      for (const row of data) {
        const line = make("tr");
        for (const column of table.columns) {
          const value = row[column.name];
          line.append(
            value === null || value === undefined
              ? make("td", "NULL", "null")
              : make("td", String(value)),
          );
        }
        body.append(line);
      }
      grid.replaceChildren(head, body);
      const last = Math.min(offset + PAGE_SIZE, total);
      status.textContent = total
        ? `${(offset + 1).toLocaleString()}–${last.toLocaleString()} of ${total.toLocaleString()} rows`
        : "No rows";
      previous.disabled = offset === 0;
      next.disabled = last >= total;
      error.textContent = "";
    } catch (e) {
      error.textContent = String(e);
    }
  };

  let timer = 0;
  filter.oninput = () => {
    window.clearTimeout(timer);
    timer = window.setTimeout(() => {
      offset = 0;
      void refresh();
    }, 250);
  };
  previous.onclick = () => {
    offset = Math.max(0, offset - PAGE_SIZE);
    void refresh();
  };
  next.onclick = () => {
    offset += PAGE_SIZE;
    void refresh();
  };
  await refresh();
  container.replaceChildren(toolbar, error, scroller);
}

// --- Charts and maps --------------------------------------------------------

const cleanups = new Map<number, () => void>();
let mapLibs: Promise<DeckMapLibs> | null = null;

function isDeck(spec: Card["spec"]): spec is DeckSpec {
  return (spec as DeckSpec | null)?.kind === "deck";
}

async function draw(card: Card, spec: PlotlySpec | DeckSpec): Promise<void> {
  const el = document.getElementById(`visual-${card.id}`)!;
  if (!isDeck(spec)) {
    const copy = structuredClone(spec); // Plotly writes to what it is given
    const layout = { ...copy.layout, autosize: true, height: undefined };
    await Plotly.react(el, copy.data ?? [], layout, { responsive: true, displaylogo: false });
    return;
  }
  mapLibs ??= import(/* @vite-ignore */ config.maplibre_url)
    .then((maplibregl) => ({ ...page.deck!, maplibregl }) as DeckMapLibs)
    .catch((error) => {
      mapLibs = null;
      throw new Error(`Could not load the map library. Internet access is required. (${error})`);
    });
  const libs = await mapLibs;
  cleanups.get(card.id)?.();
  const options = { streetBasemap: config.street_basemap };
  cleanups.set(card.id, page.datasightRenderDeckMap!(el, spec, "light", libs, options));
}

/** The columns a map layer uses; the server sends exactly these. */
function updateLayer(layer: DeckLayerSpec, columns: Columns, length: number): DeckLayerSpec {
  const names = Object.keys(layer.data);
  const missing = names.filter((name) => !(name in columns));
  if (missing.length) throw new Error(`the result has no column ${missing.join(", ")}`);
  const updated: DeckLayerSpec = {
    ...layer,
    length,
    data: Object.fromEntries(names.map((name) => [name, columns[name]])),
  };
  const colorColumn = layer.type === "geojson" ? layer.fill : layer.color;
  if (layer.palette && colorColumn) {
    const present = new Set(columns[colorColumn].map(String));
    updated.palette = Object.fromEntries(
      Object.entries(layer.palette).filter(([value]) => present.has(value)),
    );
  }
  if (layer.domain && colorColumn) {
    let [low, high] = [Infinity, -Infinity];
    for (const value of columns[colorColumn]) {
      const n = value === null ? NaN : Number(value);
      if (n < low) low = n;
      if (n > high) high = n;
    }
    updated.domain = low <= high ? [low, high] : undefined;
  }
  return updated;
}

/** Redraw a card's chart or map from a query's rows. Returns why it couldn't, if so. */
async function redraw(card: Card, resultIndex: number, table: Table): Promise<string> {
  if (!card.spec || !card.input_spec) return "";
  if (table.count > MAX_CHART_ROWS) {
    return `The chart was not updated: more than ${MAX_CHART_ROWS.toLocaleString()} rows.`;
  }
  const columns = await fetchColumns(table);
  try {
    if (isDeck(card.spec)) {
      // Start from the original layer, whose palette covers every original category.
      const updated = updateLayer(card.spec.layers[resultIndex], columns, table.count);
      const layers = (card.drawn ?? card.spec).layers.map((layer, i) =>
        i === resultIndex ? updated : layer,
      );
      await draw(card, { ...card.spec, layers });
      card.drawn = { ...card.spec, layers };
    } else {
      const spec = card.input_spec as PlotlySpec;
      const missing = missingColumns(spec, originalColumns.get(card.id) ?? [], columns);
      if (missing.length) throw new Error(`the result has no column ${missing.join(", ")}`);
      const resolved = resolvePlotlySpec(spec, columns, card.colors);
      await draw(card, { ...resolved, layout: { ...card.spec.layout, ...resolved.layout } });
    }
    return "";
  } catch (error) {
    return `The chart was not updated: ${error instanceof Error ? error.message : error}.`;
  }
}

/** Columns of each Plotly card's embedded result, which its spec was written against. */
const originalColumns = new Map<number, string[]>();

async function runCard(card: Card, resultIndex: number, sql: string): Promise<string> {
  const n = card.results[resultIndex];
  if (!originalColumns.has(card.id)) {
    const described = await rows(`DESCRIBE result_${card.results[0]}`);
    originalColumns.set(card.id, described.map((r) => String(r.column_name)));
  }
  const table = await materialize(`run_${n}`, sql);
  await showTable(document.getElementById(`table-${n}`)!, table);
  return redraw(card, resultIndex, table);
}

// --- Wiring -----------------------------------------------------------------

/** Run on either button or Ctrl/Cmd+Enter; `run` returns a note to show, or "". */
function wireEditor(editor: HTMLElement, run: (sql: string) => Promise<string>): void {
  const textarea = editor.querySelector("textarea")!;
  const button = editor.querySelector<HTMLButtonElement>("button.run")!;
  const message = editor.querySelector<HTMLElement>(".error")!;
  // The shortcut to the sortable table over all rows, until the first run shows it.
  const explore = editor.querySelector<HTMLButtonElement>("button.explore");
  const label = button.textContent;
  const go = async (): Promise<void> => {
    if (button.disabled) return;
    button.disabled = true;
    button.textContent = connection ? "Running..." : "Starting query engine...";
    if (explore) {
      explore.disabled = true;
      explore.textContent = button.textContent;
    }
    message.textContent = "";
    try {
      message.textContent = await run(textarea.value);
      explore?.remove();
    } catch (error) {
      message.textContent = error instanceof Error ? error.message : String(error);
    } finally {
      button.disabled = false;
      button.textContent = label;
      if (explore) {
        explore.disabled = false;
        explore.textContent = "Explore all rows";
      }
    }
  };
  button.onclick = () => void go();
  if (explore) explore.onclick = () => void go();
  textarea.onkeydown = (event) => {
    if (event.key === "Enter" && (event.ctrlKey || event.metaKey)) {
      event.preventDefault();
      void go();
    }
  };
}

const consoleEditor = document.getElementById("console");
if (consoleEditor) {
  wireEditor(consoleEditor, async (sql) => {
    const table = await materialize("run_console", sql);
    await showTable(document.getElementById("table-console")!, table);
    return "";
  });
}
for (const card of config.cards) {
  card.results.forEach((n, i) => {
    wireEditor(document.getElementById(`editor-${n}`)!, (sql) => runCard(card, i, sql));
  });
  if (card.spec) {
    draw(card, card.spec).catch((error) => {
      document.getElementById(`visual-${card.id}`)!.textContent = String(error);
    });
  }
}
