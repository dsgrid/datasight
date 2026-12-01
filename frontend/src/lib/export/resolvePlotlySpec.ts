/**
 * Port of `resolve_plotly_spec` (src/datasight/agent.py) for exported pages,
 * which have no server. Both sides run tests/fixtures/plotly_resolve_cases.json;
 * change them together.
 *
 * ponytail: text columns that look like dates are not parsed as `coerce_dates`
 * does. Plotly reads ISO dates itself, so only unusual date text differs.
 */

export type Columns = Record<string, unknown[]>;
export interface PlotlySpec {
  data?: Record<string, unknown>[];
  layout?: Record<string, unknown>;
}

type Trace = Record<string, unknown>;

function isRecord(value: unknown): value is Record<string, unknown> {
  return !!value && typeof value === "object" && !Array.isArray(value);
}

function isLiteral(value: Record<string, unknown>): boolean {
  return "literal" in value && Object.keys(value).length === 1;
}

function hasColumn(columns: Columns, name: unknown): name is string {
  return typeof name === "string" && Object.hasOwn(columns, name);
}

/** Names of the columns `value` refers to, at any depth. */
function columnRefs(value: unknown, columns: Columns): string[] {
  if (Array.isArray(value)) return value.flatMap((item) => columnRefs(item, columns));
  if (isRecord(value)) {
    return isLiteral(value) ? [] : Object.values(value).flatMap((v) => columnRefs(v, columns));
  }
  return hasColumn(columns, value) ? [value] : [];
}

function resolveValue(value: unknown, columns: Columns): unknown {
  if (Array.isArray(value)) return value.map((item) => resolveValue(item, columns));
  if (isRecord(value)) {
    if (isLiteral(value)) return value.literal;
    return Object.fromEntries(
      Object.entries(value).map(([k, v]) => [k, resolveValue(v, columns)]),
    );
  }
  return hasColumn(columns, value) ? columns[value] : value;
}

/** Match Python's `str()` for the group values that differ from JavaScript's. */
function groupName(value: unknown): string {
  return typeof value === "boolean" ? (value ? "True" : "False") : String(value);
}

function compareGroups(a: unknown, b: unknown): number {
  if (typeof a === "number" && typeof b === "number") return a - b;
  const [x, y] = [String(a), String(b)];
  return x < y ? -1 : x > y ? 1 : 0;
}

function traceRefs(trace: Trace, columns: Columns): string[] {
  const { type: _type, mode: _mode, name: _name, ...rest } = trace;
  return columnRefs(rest, columns);
}

function splitTraceByGroup(trace: Trace, columns: Columns): [Trace, Columns][] {
  if (!hasColumn(columns, trace.name) || traceRefs(trace, columns).length === 0) {
    return [[trace, columns]];
  }
  const rowsByGroup = new Map<unknown, number[]>();
  columns[trace.name].forEach((value, row) => {
    if (value === null || value === undefined) return;
    const rows = rowsByGroup.get(value);
    if (rows) rows.push(row);
    else rowsByGroup.set(value, [row]);
  });
  return [...rowsByGroup.keys()].sort(compareGroups).map((value) => {
    const rows = rowsByGroup.get(value)!;
    const subset = Object.fromEntries(
      Object.entries(columns).map(([name, values]) => [name, rows.map((row) => values[row])]),
    );
    return [{ ...trace, name: groupName(value) }, subset];
  });
}

/** Columns the spec was written against that a new result no longer has. */
export function missingColumns(spec: PlotlySpec, original: string[], current: Columns): string[] {
  const all = Object.fromEntries(original.map((name) => [name, []]));
  const used = new Set(
    (spec.data ?? []).flatMap((trace) => [...traceRefs(trace, all), ...columnRefs(trace.name, all)]),
  );
  return [...used].filter((name) => !hasColumn(current, name));
}

function isNumericOrDateLike(value: unknown): boolean {
  const text = String(value).trim();
  return (
    /^-?\d+(\.\d+)?$/.test(text) || /^\d{4}([-/]\d{1,2}([-/]\d{1,2})?)?$/.test(text)
  );
}

function isUnset(value: unknown): boolean {
  return value === undefined || value === null || value === "";
}

/** Port of `apply_consistent_category_colors`, with the colors looked up in `colors`. */
function applyCategoryColors(trace: Trace, colors: Record<string, string>): void {
  const type = String(trace.type ?? "").toLowerCase();
  const marker: Trace = isRecord(trace.marker) ? { ...trace.marker } : {};
  const setMarker = (key: string, color: unknown): void => {
    if (!isUnset(marker[key])) return;
    marker[key] = color;
    trace.marker = marker;
  };
  const all = (values: unknown[]): string[] | null => {
    const found = values.map((v) => colors[String(v)]);
    return found.every((color) => color !== undefined) ? found : null;
  };

  const named = !isUnset(trace.name);
  const color = named ? colors[String(trace.name)] : undefined;
  if (color) {
    if (type === "scatter" || type === "line") {
      const line: Trace = isRecord(trace.line) ? trace.line : {};
      if (isUnset(line.color)) trace.line = { ...line, color };
      setMarker("color", color);
    } else if (type !== "pie") {
      setMarker("color", color);
    }
  }
  if (type === "pie" && Array.isArray(trace.labels)) {
    const found = all(trace.labels);
    if (found) setMarker("colors", found);
  }
  if (
    type === "bar" &&
    !named &&
    Array.isArray(trace.x) &&
    trace.x.length > 0 &&
    !trace.x.every(isNumericOrDateLike)
  ) {
    const found = all(trace.x);
    if (found) setMarker("color", found);
  }
}

/** Replace column names in a Plotly spec with the columns' values. */
export function resolvePlotlySpec(
  spec: PlotlySpec,
  columns: Columns,
  colors: Record<string, string> = {},
): PlotlySpec {
  const data = (spec.data ?? []).flatMap((trace) =>
    splitTraceByGroup(trace, columns).map(([split, rows]) => {
      const resolved = Object.fromEntries(
        Object.entries(split).map(([key, value]) => [
          key,
          key === "type" || key === "name" ? value : resolveValue(value, rows),
        ]),
      );
      applyCategoryColors(resolved, colors);
      return resolved;
    }),
  );
  return "layout" in spec ? { data, layout: spec.layout } : { data };
}
