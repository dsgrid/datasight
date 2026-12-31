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
