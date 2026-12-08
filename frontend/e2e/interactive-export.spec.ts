import { execFileSync } from "node:child_process";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { expect, test } from "@playwright/test";

/**
 * Exports a session with the CLI and opens it from file://, with no server.
 * Needs internet access: the page loads DuckDB WASM from jsDelivr.
 */

const SERIES =
  "WITH RECURSIVE t(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM t WHERE i < 1000) ";
const ROWS_SQL = SERIES + "SELECT i, 'plant ' || i AS plant FROM t";
const CHART_SQL =
  SERIES +
  "SELECT CASE WHEN i % 2 = 0 THEN 'wind' ELSE 'solar' END AS fuel, i AS month, i * 10 AS mwh " +
  "FROM t WHERE i <= 12";
const CHART_SPEC = { data: [{ type: "bar", x: "month", y: "mwh", name: "fuel" }] };

function turn(tool: string, input: { sql: string; plotly_spec?: unknown }) {
  const result = input.plotly_spec
    ? { type: "chart", html: "", title: "Generation", plotly_spec: input.plotly_spec }
    : { type: "table", html: "<table></table>" };
  return [
    { event: "user_message", data: { text: "A question" } },
    { event: "tool_start", data: { tool, input } },
    { event: "tool_result", data: result },
    { event: "tool_done", data: { tool, sql: input.sql } },
  ];
}

let projectDir: string;
let exported: string;

test.beforeAll(() => {
  projectDir = mkdtempSync(path.join(tmpdir(), "datasight-export-"));
  // An empty file is a valid SQLite database, and the queries use no tables.
  writeFileSync(path.join(projectDir, "empty.sqlite"), "");
  writeFileSync(path.join(projectDir, ".env"), "DB_MODE=sqlite\nDB_PATH=empty.sqlite\n");
  const conversations = path.join(projectDir, ".datasight", "conversations");
  mkdirSync(conversations, { recursive: true });
  writeFileSync(
    path.join(conversations, "s1.json"),
    JSON.stringify({
      title: "Interactive",
      events: [
        ...turn("run_sql", { sql: ROWS_SQL }),
        ...turn("visualize_data", { sql: CHART_SQL, plotly_spec: CHART_SPEC }),
      ],
    }),
  );
  exported = path.join(projectDir, "session.html");
  const datasight = (...args: string[]) =>
    execFileSync("uv", ["run", "--no-sync", "datasight", ...args, "--project-dir", projectDir], {
      env: { ...process.env, DB_MODE: "sqlite", DB_PATH: "empty.sqlite" },
    });
  datasight("migrate");
  datasight("export", "s1", "--format", "interactive", "-o", exported);
});

test.afterAll(() => rmSync(projectDir, { recursive: true, force: true }));

test("queries embedded results from file://", async ({ page }) => {
  test.setTimeout(90_000);
  const wasm: string[] = [];
  page.on("request", (r) => r.url().includes("duckdb") && wasm.push(r.url()));
  await page.goto(pathToFileURL(exported).href);
  await expect(page.locator("#visual-2 .main-svg").first()).toBeVisible({ timeout: 15000 });
  expect(wasm).toEqual([]); // opening the file costs nothing

  const run = async (editor: string, sql: string) => {
    await page.locator(`${editor} textarea`).fill(sql);
    await page.locator(`${editor} button.run`).click();
    await expect(page.locator(`${editor} button.run`)).toHaveText("Run", { timeout: 60_000 });
  };

  // One click turns the static first rows into a sortable table of every row.
  await page.locator("#editor-1 button.explore").click();
  await expect(page.locator("#table-1 .grid-status")).toContainText("1,000 rows", {
    timeout: 60_000,
  });
  await expect(page.locator("#editor-1 button.explore")).toHaveCount(0);

  // Edit a card's SQL. All 1000 rows are there, not the 200 of a static table.
  await page.locator("#editor-1 summary").click();
  await run("#editor-1", "SELECT count(*) AS n FROM result_1");
  await expect(page.locator("#table-1 tbody td")).toHaveText(["1000"]);

  // Sorting and filtering cover every row.
  await run("#editor-1", "SELECT * FROM result_1 -- all of it");
  await expect(page.locator("#table-1 .grid-status")).toContainText("1,000 rows");
  const firstCell = page.locator("#table-1 tbody td").first();
  await page.locator("#table-1 th button").first().click();
  await expect(firstCell).toHaveText("1");
  await page.locator("#table-1 th button").first().click();
  await expect(firstCell).toHaveText("1000");
  await page.locator("#table-1 input").fill("plant 777");
  await expect(firstCell).toHaveText("777");

  // The chart follows the query, grouped and colored as before.
  await page.locator("#editor-2 summary").click();
  await run("#editor-2", "SELECT * FROM result_2 WHERE fuel = 'wind'");
  const traces = await page.evaluate(() =>
    (document.getElementById("visual-2") as any).data.map((t: any) => [
      t.name,
      t.y.length,
      t.marker.color,
    ]),
  );
  expect(traces).toEqual([["wind", 6, "#17becf"]]);

  // A query without the chart's columns keeps the chart and says why.
  await run("#editor-2", "SELECT count(*) AS n FROM result_2");
  await expect(page.locator("#editor-2 .error")).toContainText("no column");
  await expect(page.locator("#table-2 tbody td")).toHaveText(["12"]);

  // Tables keep integers that a JavaScript number can't hold.
  await run("#console", "SELECT 9007199254740993 AS big, 0.10::DECIMAL(18,2) AS price");
  await expect(page.locator("#table-console tbody td")).toHaveText(["9007199254740993", "0.10"]);

  // The console joins results; errors show inline.
  await run("#console", "SELECT a.plant FROM result_1 a JOIN result_2 b ON a.i = b.mwh");
  await expect(page.locator("#table-console .grid-status")).toContainText("12 rows");
  await run("#console", "SELECT nope FROM result_1");
  await expect(page.locator("#console [role=alert]")).toContainText("nope");
});
