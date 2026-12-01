import { readFileSync } from "node:fs";
import path from "node:path";
import { describe, expect, it } from "vitest";
import { missingColumns, resolvePlotlySpec } from "$lib/export/resolvePlotlySpec";

const cases = JSON.parse(
  readFileSync(
    path.resolve(__dirname, "../../tests/fixtures/plotly_resolve_cases.json"),
    "utf-8",
  ),
) as any[];

describe("resolvePlotlySpec matches resolve_plotly_spec in Python", () => {
  it.each(cases.map((c) => [c.name, c]))("%s", (_name, c) => {
    expect(resolvePlotlySpec(c.spec, c.columns, c.colors)).toEqual(c.expected);
  });
});

it("missingColumns reports refs a new result dropped, at any depth", () => {
  const spec = {
    data: [{ type: "scatter", name: "g", x: "x", marker: { size: "mw" }, text: { literal: "y" } }],
  };
  expect(missingColumns(spec, ["g", "x", "mw", "y"], { x: [1] }).sort()).toEqual(["g", "mw"]);
});
