import { test, expect } from "@playwright/test";

/**
 * Replays a stored conversation holding a canned map. No LLM, database or
 * basemap is needed: boot endpoints are mocked and basemap requests fail, so
 * this also covers the offline fallback.
 */

const N = 41;
// A dense block of points around the view's center, so a hover can't miss.
const offsets = Array.from({ length: N * N }, (_, i) => [
  ((i % N) - (N - 1) / 2) * 0.02,
  (Math.floor(i / N) - (N - 1) / 2) * 0.02,
]);
const MAP_SPEC = {
  kind: "deck",
  title: "Wind plants",
  view: { lat: 40, lon: -100, zoom: 8 },
  layers: [
    {
      type: "scatter",
      lat: "lat",
      lon: "lon",
      color: "fuel",
      tooltip: ["plant"],
      data: {
        lat: offsets.map(([, dy]) => 40 + dy),
        lon: offsets.map(([dx]) => -100 + dx),
        fuel: offsets.map(() => "wind"),
        plant: offsets.map(() => "<b>Prairie Wind</b>"),
      },
      length: offsets.length,
      palette: { wind: "#17becf" },
    },
  ],
};

const EVENTS = [
  { event: "user_message", data: { text: "Where are the wind plants?" } },
  {
    event: "tool_result",
    data: { type: "chart", html: "", title: "Wind plants", plotly_spec: MAP_SPEC },
  },
  { event: "assistant_message", data: { text: "Here they are." } },
];

const DASHBOARD = { items: [], columns: 0, filters: [] };

test("renders a map result and shows a tooltip on hover", async ({ page }) => {
  const responses: Array<[string | RegExp, unknown]> = [
    [
      "**/api/project",
      { loaded: true, path: "/tmp/mock", name: "mock", is_ephemeral: false, sql_dialect: "duckdb" },
    ],
    ["**/api/schema", { tables: [] }],
    ["**/api/queries", { queries: [] }],
    ["**/api/recipes", { examples: [], recipes: [] }],
    ["**/api/bookmarks", { bookmarks: [] }],
    ["**/api/reports", { reports: [] }],
    ["**/api/conversations", { conversations: [] }],
    ["**/api/dashboard*", DASHBOARD],
    ["**/api/measures/editor/catalog", { ok: true, measures: [] }],
    ["**/api/project-health", { checks: [] }],
    [/\/api\/conversations\/[^/]+$/, { events: EVENTS, title: "Map", dashboard: DASHBOARD }],
  ];
  for (const [url, body] of responses) {
    await page.route(url, (route) =>
      route.fulfill({ contentType: "application/json", body: JSON.stringify(body) }),
    );
  }
  await page.route(/cartocdn\.com/, (route) => route.abort());

  await page.goto("/");
  const map = page.locator("[data-deck-map]");
  await expect(map.locator("canvas").first()).toBeVisible({ timeout: 15000 });
  await expect(map.locator("[data-map-legend]")).toContainText("wind");
  await expect(map.locator("[data-map-notice]")).toBeVisible();

  const tooltip = map.locator("[data-map-tooltip]");
  await map.scrollIntoViewIfNeeded();
  await expect(async () => {
    const box = (await map.boundingBox())!;
    await page.mouse.move(box.x + box.width / 2 + 10, box.y + box.height / 2 + 10);
    await page.mouse.move(box.x + box.width / 2, box.y + box.height / 2);
    await expect(tooltip).toBeVisible({ timeout: 1000 });
  }).toPass({ timeout: 15000 });
  // Values are data: markup in them is shown, not interpreted.
  await expect(tooltip).toContainText("<b>Prairie Wind</b>");
});
