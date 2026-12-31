import { existsSync, readFileSync } from "node:fs";
import path from "node:path";
import { expect, test, type Page } from "@playwright/test";

/**
 * Puts the custom elements in a page that is not datasight's, served from another path.
 * Needs `npm run build:embed`, and no server.
 */

const DIST = path.resolve(import.meta.dirname, "../dist-embed");
const ORIGIN = "http://embed.test";
const TYPES: Record<string, string> = {
  ".js": "text/javascript",
  ".mjs": "text/javascript",
  ".css": "text/css",
};

const CHART = {
  data: [{ type: "bar", x: ["wind", "solar"], y: [120, 80] }],
  layout: { title: { text: "Net generation" } },
};
const MAP = {
  kind: "deck",
  view: { lat: 40, lon: -100, zoom: 5 },
  layers: [
    {
      type: "scatter",
      lat: "lat",
      lon: "lon",
      color: "fuel",
      data: { lat: [40], lon: [-100], fuel: ["wind"] },
      length: 1,
      palette: { wind: "#17becf" },
    },
  ],
};
const table = (rows: number[]) =>
  "<div class='table-toolbar'><input placeholder='Filter rows...'></div>" +
  "<table><thead><tr><th data-col='0'>mwh<span class='sort-arrow'></span></th></tr></thead><tbody>" +
  rows.map((mwh) => `<tr><td>${mwh}</td></tr>`).join("") +
  "</tbody></table>";

/** Requests to anywhere else, of which there should be none */
async function open(page: Page, body: string, head = ""): Promise<string[]> {
  expect(existsSync(DIST), "run `npm run build:embed` first").toBe(true);
  const others: string[] = [];
  await page.route("**/*", (route) => {
    const url = new URL(route.request().url());
    if (url.origin !== ORIGIN) {
      others.push(url.href);
      return route.abort();
    }
    if (url.pathname === "/") {
      const script = '<script type="module" src="/vendor/ds/datasight-embed.js"></script>';
      return route.fulfill({
        contentType: "text/html",
        body: `<!DOCTYPE html><html><head>${head}${script}</head><body>${body}</body></html>`,
      });
    }
    const file = path.join(DIST, url.pathname.replace("/vendor/ds/", ""));
    if (!existsSync(file)) return route.fulfill({ status: 404 });
    return route.fulfill({
      contentType: TYPES[path.extname(file)] ?? "application/octet-stream",
      body: readFileSync(file),
    });
  });
  await page.goto(ORIGIN);
  return others;
}

const attribute = (value: unknown) => JSON.stringify(value).replaceAll('"', "&quot;");

test("a chart takes its spec from the page, and its colors and theme", async ({ page }) => {
  const others = await open(
    page,
    `<datasight-chart style="height: 400px" spec="${attribute(CHART)}"></datasight-chart>`,
    `<style>
       .relative { display: none }
       datasight-chart { --surface: rgb(1, 2, 3); --chart-font: Georgia }
     </style>`,
  );
  const chart = page.locator("datasight-chart");
  await expect(chart.locator(".bars .point")).toHaveCount(2);
  await expect(chart.locator(".gtitle")).toHaveText("Net generation");
  await expect(chart.locator(".gtitle")).toHaveCSS("font-family", "Georgia");
  const background = chart.locator(".main-svg").first();
  await expect(background).toHaveCSS("background-color", "rgb(1, 2, 3)");
  // The styles of Plotly and Tailwind are there, and only in the shadow root.
  await expect(chart.locator(".modebar-container")).toHaveCSS("position", "absolute");
  await expect(chart.locator("[class*=border-border]")).toHaveCSS("border-top-style", "solid");
  await expect(page.locator("body")).toHaveCSS("margin-top", "8px");
  // Nothing offers to send the data to Plotly.
  await expect(chart.locator(".modebar-btn")).not.toHaveCount(0);
  await expect(chart.locator('[data-title*="Share"]')).toHaveCount(0);

  const axis = chart.locator(".gridlayer path").first();
  await expect(axis).toHaveCSS("stroke", "rgb(238, 238, 238)");
  await page.evaluate(() => document.documentElement.setAttribute("data-theme", "dark"));
  await expect(axis).toHaveCSS("stroke", "rgb(48, 54, 61)");
  // The page still decides, and an update in place of the page changes nothing.
  await expect(background).toHaveCSS("background-color", "rgb(1, 2, 3)");
  await chart.evaluate((el) => el.removeAttribute("data-theme"));
  await expect(chart).toHaveAttribute("data-theme", "dark");
  expect(others).toEqual([]);
});

test("a chart follows its spec, also from before the script loaded", async ({ page }) => {
  await open(
    page,
    `<datasight-chart style="height: 400px"></datasight-chart>
     <script>document.querySelector("datasight-chart").spec = ${JSON.stringify(CHART)}</script>`,
  );
  const chart = page.locator("datasight-chart");
  await expect(chart.locator(".bars .point")).toHaveCount(2);
  await chart.evaluate((el, spec) => Object.assign(el, { spec }), {
    data: [{ type: "bar", x: ["wind"], y: [1] }],
  });
  await expect(chart.locator(".bars .point")).toHaveCount(1);
  // Moving it in the page draws it again.
  await chart.evaluate((el) => document.body.append(document.createElement("hr"), el));
  await expect(chart.locator(".bars .point")).toHaveCount(1);
});

test("a map draws with bundled outlines and nothing from elsewhere", async ({ page }) => {
  const others = await open(
    page,
    `<datasight-chart style="height: 400px; --text: rgb(1, 2, 3)" spec="${attribute(MAP)}"></datasight-chart>`,
  );
  const chart = page.locator("datasight-chart");
  await expect(chart.locator("[data-map-legend]")).toContainText("wind");
  await expect(chart.locator("[data-map-legend]")).toHaveCSS("color", "rgb(1, 2, 3)");
  await expect(chart.locator(".maplibregl-ctrl-top-right")).toHaveCSS("position", "absolute");
  await expect(chart.locator("canvas.maplibregl-canvas")).toBeVisible();
  await expect(chart).not.toContainText("failed");
  expect(others).toEqual([]);
});

test("a table sorts, filters and downloads, also after it has changed", async ({ page }) => {
  await open(
    page,
    `<datasight-table filename="generation" style="--table-header: rgb(1, 2, 3)"></datasight-table>
     <script>document.documentElement.setAttribute("data-theme", "dark")</script>`,
  );
  const element = page.locator("datasight-table");
  await element.evaluate((el, html) => Object.assign(el, { html }), table([3, 1, 2]));
  await expect(element).toContainText("3 rows");
  await element.evaluate(
    (el, html) => Object.assign(el, { html }),
    table(Array.from({ length: 30 }, (_, i) => 30 - i)),
  );
  await expect(element).toContainText("Page 1 of 2");
  await element.locator("th").click();
  await expect(element.locator("td").first()).toHaveText("1");
  // Only the toolbar of the component, and not the one in the HTML of the server
  await element.getByPlaceholder("Filter rows...").filter({ visible: true }).fill("30");
  await expect(element).toContainText("1 row");
  // A new table keeps the filter, as its field still shows it.
  await element.evaluate((el, html) => Object.assign(el, { html }), table([30, 31, 230]));
  await expect(element).toContainText("2 rows");
  await expect(element.locator("th")).toHaveCSS("background-color", "rgb(1, 2, 3)");
  const download = page.waitForEvent("download");
  await element.getByText("Download CSV").click();
  expect((await download).suggestedFilename()).toBe("generation.csv");
});

const CARDS = [
  { id: 1, type: "section", markdown: "## Wind and sun\n![](https://example.org/a.png)" },
  { id: 2, type: "chart", title: "Bars", run: "out/base", sql: "SELECT 1", plotly_spec: { data: [] } },
  { id: 3, type: "chart", title: "Places", render_plotly_spec: MAP },
  { id: 4, type: "table", title: "Rows", html: table([3, 1, 2]) },
];

/** Keeps in `window` what the dashboard asks of its page */
const HOST = `<script type="module">
  const own = document.querySelector("datasight-dashboard");
  window.saved = []; window.ran = [];
  own.host = {
    save: async (data) => { window.saved.push(structuredClone(data)) },
    runCard: async (item, filters) => {
      window.ran.push({ run: item.run, filters });
      return { ok: true, plotly_spec: ${JSON.stringify(CHART)}, meta: { columns: ["fuel", "mwh"], row_count: 2 } };
    },
    filterValues: async () => ({ ok: true, values: ["wind", "solar"] }),
    export: async (data) => {
      const { dashboardPage } = await import("/vendor/ds/datasight-embed.js");
      const script = await (await fetch("/vendor/ds/datasight-page.js")).text();
      return dashboardPage(data, script, "datasight-dashboard { --surface: rgb(1, 2, 3) }");
    },
  };
  own.data = { title: "A \\u003c/script> title", columns: 2, items: ${JSON.stringify(CARDS)} };
</script>`;

const asks = (page: Page, name: string) =>
  page.evaluate((name) => (window as unknown as Record<string, any[]>)[name], name);

test("a dashboard is run, filtered and saved by its page", async ({ page }) => {
  const others = await open(page, `<datasight-dashboard></datasight-dashboard>${HOST}`);
  const own = page.locator("datasight-dashboard");
  // Only the card that has never run is run, with all that the page has put in it.
  await expect(own.locator(".bars .point")).toHaveCount(2);
  expect(await asks(page, "ran")).toEqual([{ run: "out/base", filters: [] }]);
  expect(await asks(page, "saved")).toEqual([]);
  // The styles of the toolbar are in the shadow root.
  await expect(own.locator(".dashboard-toolbar")).toHaveCSS("display", "flex");
  await expect(own.locator("canvas.maplibregl-canvas")).toBeVisible();
  // So are Tailwind's paddings.
  await expect(own.locator("[draggable] > .px-3").first()).toHaveCSS("padding-left", "12px");

  await own.getByPlaceholder("value").fill("wind");
  await own.getByText("Add Filter").click();
  await expect(own.getByText("Dashboard filter applied")).toBeVisible();
  expect((await asks(page, "ran"))[1].filters[0]).toMatchObject({ column: "fuel", value: "wind" });
  await own.getByText("+ Note").click();
  await expect.poll(async () => (await asks(page, "saved")).at(-1)?.items.length).toBe(5);
  await own.getByText("Sync Scales").click();
  await expect(own.getByText("Need at least 2 charts")).toBeVisible();
  // Only the picture in the note: what a page loads is up to its own policy.
  expect(others).toEqual(["https://example.org/a.png"]);
});

test("an exported dashboard opens as a file, and only shows", async ({ page, context }, info) => {
  await open(page, `<datasight-dashboard></datasight-dashboard>${HOST}`);
  const own = page.locator("datasight-dashboard");
  await expect(own.locator(".bars .point")).toHaveCount(2);
  const download = page.waitForEvent("download");
  await own.getByText("Export", { exact: true }).click();
  const file = info.outputPath("dashboard.html");
  await (await download).saveAs(file);

  await context.setOffline(true);
  const shown = await context.newPage();
  const errors: string[] = [];
  shown.on("pageerror", (error) => errors.push(error.message));
  const requests: string[] = [];
  shown.on("requestfailed", (r) => requests.push(`${r.url()} ${r.failure()?.errorText}`));
  shown.on("requestfinished", (r) => requests.push(r.url()));
  await shown.goto(`file://${file}`);
  const copy = shown.locator("datasight-dashboard");
  await expect(copy.locator("h1")).toHaveText("A </script> title");
  await expect(copy.locator(".bars .point")).toHaveCount(2);
  await expect(copy.locator(".main-svg").first()).toHaveCSS("background-color", "rgb(1, 2, 3)");
  await expect(copy.locator("canvas.maplibregl-canvas")).toBeVisible();
  await expect(copy.locator("[data-map-legend]")).toContainText("wind");
  await expect(copy).not.toContainText("failed");
  await expect(copy.locator("td")).toHaveCount(3);
  await expect(copy.locator("h2")).toHaveText("Wind and sun");
  await expect(copy.locator(".dashboard-toolbar, textarea, [title=Remove]")).toHaveCount(0);
  expect(errors).toEqual([]);
  // The policy of the page stops even the picture in the note, which could carry data away.
  expect(requests.filter((url) => /^https?:/.test(url))).toEqual(["https://example.org/a.png csp"]);
  // Nor can a form in a note send anything.
  const sent = await shown.evaluate(
    () =>
      new Promise((resolve) => {
        document.addEventListener("securitypolicyviolation", (e) => resolve(e.effectiveDirective));
        const form = Object.assign(document.createElement("form"), { action: "https://example.org/" });
        document.body.append(form);
        form.submit();
        setTimeout(() => resolve("sent"), 1000);
      }),
  );
  expect(sent).toBe("form-action");
});

test("a table can leave its download to the page", async ({ page }) => {
  await open(page, `<datasight-table no-csv html="${table([1]).replaceAll('"', "&quot;")}"></datasight-table>`);
  await expect(page.locator("datasight-table")).toContainText("1 row");
  await expect(page.locator("datasight-table").getByText("Download CSV")).toHaveCount(0);
});

/** A page whose cards have only SQL. Card 2 has no column `fuel`, and `slow` waits for `window.go`. */
const LATER = (data: unknown) => `<script>
  const own = document.querySelector("datasight-dashboard");
  window.saved = []; window.ran = []; window.cleared = [];
  const gate = new Promise((ok) => { window.go = ok });
  own.host = {
    save: async (data) => { window.saved.push(structuredClone(data)) },
    clear: async () => { window.cleared.push(true) },
    runCard: async (item, filters) => {
      window.ran.push({ sql: item.sql, filters: filters.map((f) => f.column) });
      if (item.sql === "slow") await gate;
      const columns = item.id === 2 ? ["mwh"] : ["fuel", "mwh"];
      if (filters.some((f) => !columns.includes(f.column))) return { ok: false, error: "no column", meta: { error: "no column" } };
      return { ok: true, html: "<table><tbody><tr><td>" + item.sql + "</td></tr></tbody></table>", meta: { columns } };
    },
  };
  own.data = ${JSON.stringify(data)};
</script>`;
const TABLES = [
  { id: 1, type: "table", sql: "one" },
  { id: 2, type: "table", sql: "two" },
];
const FILTER = { id: 1, column: "fuel", operator: "eq", value: "wind", scope: { type: "all" } };

test("a dashboard keeps its filters when it opens, and runs each card once", async ({ page }) => {
  await open(page, `<datasight-dashboard></datasight-dashboard>${LATER({ items: TABLES, columns: 0, filters: [FILTER] })}`);
  const own = page.locator("datasight-dashboard");
  await expect(own.locator("td")).toHaveText(["one", "two"]);
  await page.waitForTimeout(200);
  expect(await asks(page, "saved")).toEqual([]);
  expect(await own.evaluate((el) => (el as any).data.filters.length)).toBe(1);
  // The second one fails with a filter on a column that it does not have, and then runs without.
  expect(await asks(page, "ran")).toEqual([
    { sql: "one", filters: ["fuel"] },
    { sql: "two", filters: ["fuel"] },
    { sql: "two", filters: [] },
  ]);
});

test("another dashboard replaces all of the one before", async ({ page }) => {
  const note = (markdown: string) => ({ id: 9, type: "note", markdown });
  const section = (markdown: string) => ({ id: 8, type: "section", markdown });
  const first = { items: [{ ...TABLES[0], sql: "slow" }, note("old note"), section("old section")], columns: 0 };
  await open(page, `<datasight-dashboard></datasight-dashboard>${LATER(first)}`);
  const own = page.locator("datasight-dashboard");
  await expect(own).toContainText("old section");
  await own.evaluate((el, items) => Object.assign(el, { data: { items, columns: 0 } }), [
    TABLES[0],
    note("new note"),
    section("new section"),
  ]);
  await expect(own.locator("td")).toHaveText("one");
  await page.evaluate(() => (window as any).go());
  await page.waitForTimeout(200);
  await expect(own.locator("td")).toHaveText("one");
  await expect(own).toContainText("new section");
  await expect(own.locator("textarea").first()).toHaveValue("new note");
});

test("a dashboard keeps its changes when it moves or gets another host", async ({ page }) => {
  await open(page, `<datasight-dashboard></datasight-dashboard><main></main>${LATER({ items: TABLES, columns: 0 })}`);
  const own = page.locator("datasight-dashboard");
  await expect(own.locator("td")).toHaveText(["one", "two"]);
  await own.getByText("+ Note").click();
  await own.evaluate((el) => document.querySelector("main")!.append(el));
  await expect(own.locator("textarea")).toHaveCount(1);
  await own.evaluate((el) => Object.assign(el, { host: { ...(el as any).host } }));
  await expect(own.locator("textarea")).toHaveCount(1);
  await expect(own.locator("td")).toHaveText(["one", "two"]);
  expect(await asks(page, "ran")).toHaveLength(2);
  page.on("dialog", (dialog) => dialog.accept());
  await own.getByText("Clear Dashboard").click();
  await expect.poll(async () => (await asks(page, "cleared")).length).toBe(1);
});
