/**
 * Draws a map spec (`kind: "deck"`) with deck.gl over a MapLibre backdrop: bundled
 * outlines by default, or a street map from a third party if asked for.
 *
 * The libraries are passed in, so the app (npm modules, loaded lazily) and the
 * exported HTML pages (CDN builds) share this one renderer. It must not import
 * anything at runtime: `vite.export.config.ts` inlines it into exports as is.
 */
import type { Layer, PickingInfo } from "@deck.gl/core";
import type { MapboxOverlay } from "@deck.gl/mapbox";
import type {
  ArcLayer,
  GeoJsonLayer,
  LineLayer,
  ScatterplotLayer,
} from "@deck.gl/layers";
import type { HexagonLayer } from "@deck.gl/aggregation-layers";
import type { Map as MapLibreMap, NavigationControl, StyleSpecification } from "maplibre-gl";

export interface DeckLayerSpec {
  type: "scatter" | "line" | "arc" | "hexagon" | "geojson";
  sql?: string;
  /** Raw result columns. Every other string setting names one of these. */
  data: Record<string, unknown[]>;
  length: number;
  lat?: string;
  lon?: string;
  radius?: string;
  color?: string;
  source?: [string, string];
  target?: [string, string];
  weight?: string;
  extruded?: boolean;
  geometry?: string;
  fill?: string;
  tooltip?: string[];
  /** Category color by value, for a text color column. */
  palette?: Record<string, string>;
  /** Range of a numeric color column. */
  domain?: [number, number];
}

export interface DeckSpec {
  kind: "deck";
  title?: string;
  view?: { lat?: number; lon?: number; zoom?: number; pitch?: number } | null;
  layers: DeckLayerSpec[];
}

export interface DeckMapLibs {
  maplibregl: { Map: typeof MapLibreMap; NavigationControl: typeof NavigationControl };
  MapboxOverlay: typeof MapboxOverlay;
  ScatterplotLayer: typeof ScatterplotLayer;
  LineLayer: typeof LineLayer;
  ArcLayer: typeof ArcLayer;
  HexagonLayer: typeof HexagonLayer;
  GeoJsonLayer: typeof GeoJsonLayer;
  /** The backdrop, from `outlines.json`. Without it the background is plain. */
  outlines?: Outlines;
}

/** Built by `scripts/build_map_outlines.py`; lines are encoded for size. */
export interface Outlines {
  land: number[][][];
  lakes: number[][][];
  countries: number[][];
  states: number[][];
}

export interface MapOptions {
  /**
   * Draw CARTO's street map. Off by default: its tile requests tell CARTO which
   * area the data is in.
   */
  streetBasemap?: boolean;
}

type Rgb = [number, number, number];
type Position = [number, number];
type Bounds = [number, number, number, number];
/**
 * A layer's drawable rows. `rows[i]` is the row in the layer's columns behind the
 * i-th drawn object, and `ends` holds its [lon, lat] points, flattened.
 */
interface Drawable {
  rows: number[];
  ends: number[][];
  bounds: Bounds | null;
  features: GeoFeature[];
}
/** What deck.gl passes to an accessor when `data` is only a length. */
interface At {
  index: number;
}
interface GeoFeature {
  type: "Feature";
  geometry: { type: string; coordinates?: unknown; geometries?: unknown[] };
  properties: { row: number };
}

const STREET_BASEMAPS: Record<string, string> = {
  light: "https://basemaps.cartocdn.com/gl/positron-gl-style/style.json",
  dark: "https://basemaps.cartocdn.com/gl/dark-matter-gl-style/style.json",
};
const PLAIN_BACKGROUND: Record<string, string> = { light: "#f2f3f0", dark: "#161b22" };
const OUTLINE_COLORS = {
  light: { water: "#dbe3e8", land: "#f7f7f4", country: "#8f9aa3", state: "#c3cad0" },
  dark: { water: "#10151b", land: "#1f262e", country: "#6b7783", state: "#3d4751" },
};

// Viridis, for numeric color columns and hexagon density.
const RAMP: Rgb[] = [
  [68, 1, 84],
  [59, 82, 139],
  [33, 145, 140],
  [94, 201, 98],
  [253, 231, 37],
];
const DEFAULT_COLOR: Rgb = [21, 168, 168];
const NULL_COLOR: Rgb = [160, 160, 160];
// For categories that are not in the server's palette (new rows in an export).
const FALLBACK_COLORS = [
  "#4e79a7",
  "#f28e2b",
  "#59a14f",
  "#e15759",
  "#76b7b2",
  "#edc948",
  "#b07aa1",
  "#9c755f",
];
const MAX_LEGEND_ENTRIES = 12;
const MIN_RADIUS_PX = 3;
const MAX_RADIUS_PX = 24;

export function isDeckSpec(value: unknown): value is DeckSpec {
  return (
    !!value &&
    typeof value === "object" &&
    (value as { kind?: unknown }).kind === "deck" &&
    Array.isArray((value as { layers?: unknown }).layers)
  );
}

function hexToRgb(hex: string): Rgb {
  const n = parseInt(hex.slice(1), 16);
  return [(n >> 16) & 255, (n >> 8) & 255, n & 255];
}

function rampColor(t: number): Rgb {
  const x = Math.min(1, Math.max(0, t)) * (RAMP.length - 1);
  const i = Math.min(RAMP.length - 2, Math.floor(x));
  return RAMP[i].map((c, k) => Math.round(c + (RAMP[i + 1][k] - c) * (x - i))) as Rgb;
}

function toNumber(value: unknown): number {
  return value === null || value === undefined || value === "" ? NaN : Number(value);
}

function position(lon: unknown, lat: unknown): Position | null {
  const x = toNumber(lon);
  const y = toNumber(lat);
  return Number.isFinite(x) && Number.isFinite(y) && Math.abs(y) <= 90 ? [x, y] : null;
}

function parseFeature(value: unknown, row: number): GeoFeature | null {
  try {
    const parsed = typeof value === "string" ? JSON.parse(value) : value;
    const geometry = parsed?.type === "Feature" ? parsed.geometry : parsed;
    if (!geometry?.coordinates && !geometry?.geometries) return null;
    return { type: "Feature", geometry, properties: { row } };
  } catch {
    return null;
  }
}

function collectPositions(geometry: GeoFeature["geometry"], out: Position[]): void {
  const visit = (node: unknown): void => {
    if (!Array.isArray(node)) return;
    if (typeof node[0] === "number") {
      const p = position(node[0], node[1]);
      if (p) out.push(p);
    } else {
      node.forEach(visit);
    }
  };
  visit(geometry.coordinates);
  for (const child of geometry.geometries ?? []) {
    collectPositions(child as GeoFeature["geometry"], out);
  }
}

function extend(bounds: Bounds | null, x: number, y: number): Bounds {
  return bounds
    ? [
        Math.min(bounds[0], x),
        Math.min(bounds[1], y),
        Math.max(bounds[2], x),
        Math.max(bounds[3], y),
      ]
    : [x, y, x, y];
}

/** Find the rows with usable coordinates; the others are left out. */
function drawable(layer: DeckLayerSpec): Drawable {
  const col = (name: string | undefined): unknown[] => (name && layer.data[name]) || [];
  const out: Drawable = { rows: [], ends: [], bounds: null, features: [] };
  if (layer.type === "geojson") {
    const geometry = col(layer.geometry);
    for (let row = 0; row < layer.length; row++) {
      const feature = parseFeature(geometry[row], row);
      if (!feature) continue;
      out.features.push(feature);
      const points: Position[] = [];
      collectPositions(feature.geometry, points);
      for (const [x, y] of points) out.bounds = extend(out.bounds, x, y);
    }
    return out;
  }
  const pairs =
    layer.type === "line" || layer.type === "arc"
      ? [layer.source ?? [], layer.target ?? []]
      : [[layer.lon, layer.lat]];
  const columns = pairs.map(([lon, lat]) => [col(lon), col(lat)]);
  out.ends = columns.map(() => []);
  for (let row = 0; row < layer.length; row++) {
    const points = columns.map(([lon, lat]) => position(lon[row], lat[row]));
    if (points.some((p) => p === null)) continue;
    out.rows.push(row);
    (points as Position[]).forEach(([x, y], end) => {
      out.ends[end].push(x, y);
      out.bounds = extend(out.bounds, x, y);
    });
  }
  return out;
}

function colorColumn(layer: DeckLayerSpec): string | undefined {
  return layer.type === "geojson" ? layer.fill : layer.color;
}

/** Category -> color for a text color column, covering values the server didn't see. */
function categoryColors(layer: DeckLayerSpec): Map<string, string> {
  const colors = new Map(Object.entries(layer.palette ?? {}));
  for (const value of layer.data[colorColumn(layer) ?? ""] ?? []) {
    const key = String(value);
    if (value !== null && value !== undefined && !colors.has(key)) {
      colors.set(key, FALLBACK_COLORS[colors.size % FALLBACK_COLORS.length]);
    }
  }
  return colors;
}

function colorAccessor(layer: DeckLayerSpec): (row: number) => Rgb {
  const values = layer.data[colorColumn(layer) ?? ""];
  if (!values) return () => DEFAULT_COLOR;
  if (layer.domain) {
    const [lo, hi] = layer.domain;
    return (row) => {
      const v = toNumber(values[row]);
      return Number.isFinite(v) ? rampColor(hi > lo ? (v - lo) / (hi - lo) : 0.5) : NULL_COLOR;
    };
  }
  const colors = new Map<string, Rgb>();
  categoryColors(layer).forEach((hex, key) => colors.set(key, hexToRgb(hex)));
  return (row) => colors.get(String(values[row])) ?? NULL_COLOR;
}

function radiusAccessor(layer: DeckLayerSpec): (row: number) => number {
  const values = layer.radius ? layer.data[layer.radius] : undefined;
  if (!values) return () => 5;
  let max = 0;
  for (const v of values) {
    const n = Math.abs(toNumber(v));
    if (n > max) max = n;
  }
  // Area, not radius, is proportional to the value.
  return (row) => {
    const n = Math.abs(toNumber(values[row]));
    const share = max > 0 && Number.isFinite(n) ? Math.sqrt(n / max) : 0;
    return MIN_RADIUS_PX + (MAX_RADIUS_PX - MIN_RADIUS_PX) * share;
  };
}

/** A hexagon size, in meters, that gives a readable grid over the data's extent. */
function hexagonRadius(bounds: Bounds | null): number {
  if (!bounds) return 1000;
  const metersPerDegree = 111_320;
  const width =
    (bounds[2] - bounds[0]) * Math.cos((((bounds[1] + bounds[3]) / 2) * Math.PI) / 180);
  const extent = Math.max(width, bounds[3] - bounds[1]) * metersPerDegree;
  return Math.max(100, extent / 80);
}

/** `rows[l][i]` is the column row behind object `i` of layer `l`. */
export function buildLayers(
  spec: DeckSpec,
  libs: DeckMapLibs,
): { layers: Layer[]; bounds: Bounds | null; rows: number[][] } {
  let total: Bounds | null = null;
  const allRows: number[][] = [];
  const layers = spec.layers.map((layer, i) => {
    const { rows, ends, bounds, features } = drawable(layer);
    allRows.push(rows);
    if (bounds) total = extend(extend(total, bounds[0], bounds[1]), bounds[2], bounds[3]);
    const data = { length: rows.length };
    const point =
      (end: number) =>
      (_: unknown, { index }: At): Position => [ends[end][2 * index], ends[end][2 * index + 1]];
    const color = colorAccessor(layer);
    const radiusPx = radiusAccessor(layer);
    const common = { id: `layer-${i}`, pickable: true };
    switch (layer.type) {
      case "line":
        return new libs.LineLayer({
          ...common,
          data,
          getSourcePosition: point(0),
          getTargetPosition: point(1),
          getColor: (_, { index }) => color(rows[index]),
          getWidth: 2,
        });
      case "arc":
        return new libs.ArcLayer({
          ...common,
          data,
          getSourcePosition: point(0),
          getTargetPosition: point(1),
          getSourceColor: (_, { index }) => color(rows[index]),
          getTargetColor: (_, { index }) => color(rows[index]),
          getWidth: 2,
        });
      case "hexagon": {
        const weights = layer.weight ? layer.data[layer.weight] : undefined;
        const weight = (_: unknown, { index }: At) =>
          weights ? toNumber(weights[rows[index]]) || 0 : 1;
        const radius = hexagonRadius(bounds);
        return new libs.HexagonLayer({
          ...common,
          data,
          getPosition: point(0),
          getColorWeight: weight,
          getElevationWeight: weight,
          colorAggregation: "SUM",
          elevationAggregation: "SUM",
          colorRange: RAMP,
          radius,
          extruded: layer.extruded === true,
          elevationRange: [0, radius * 20],
          opacity: 0.75,
        });
      }
      case "geojson":
        return new libs.GeoJsonLayer<{ row: number }>({
          ...common,
          data: features as never,
          getFillColor: (f) => [...color((f as unknown as GeoFeature).properties.row), 170],
          getLineColor: [90, 90, 90, 200],
          lineWidthMinPixels: 1,
          getPointRadius: 5,
          pointRadiusUnits: "pixels",
        });
      default:
        return new libs.ScatterplotLayer({
          ...common,
          data,
          getPosition: point(0),
          getFillColor: (_, { index }) => [...color(rows[index]), 200],
          getRadius: (_, { index }) => radiusPx(rows[index]),
          radiusUnits: "pixels",
          billboard: true, // stay round on a tilted map
          stroked: true,
          getLineColor: [255, 255, 255, 160],
          lineWidthMinPixels: 0.5,
        });
    }
  });
  return { layers, bounds: total, rows: allRows };
}

function formatValue(value: unknown): string {
  if (value === null || value === undefined) return "—";
  if (typeof value === "number") {
    return value.toLocaleString(undefined, { maximumFractionDigits: 4 });
  }
  return String(value);
}

/**
 * Tooltip lines for a hovered object. `info.object` is set only for hexagon bins and
 * GeoJSON features; columnar layers report the object's index.
 */
export function tooltipLines(
  layer: DeckLayerSpec,
  rows: number[],
  info: { index: number; object?: unknown },
): string[] {
  if (info.index < 0) return [];
  if (layer.type === "hexagon") {
    if (!info.object) return [];
    const bin = info.object as { count?: number; colorValue?: number };
    const lines = [`count: ${formatValue(bin.count)}`];
    if (layer.weight) lines.push(`${layer.weight}: ${formatValue(bin.colorValue)}`);
    return lines;
  }
  const row =
    layer.type === "geojson"
      ? (info.object as GeoFeature | undefined)?.properties.row
      : rows[info.index];
  if (row === undefined) return [];
  const names = layer.tooltip?.length
    ? layer.tooltip
    : [colorColumn(layer), layer.radius].filter((name): name is string => !!name);
  return names.map((name) => `${name}: ${formatValue(layer.data[name]?.[row])}`);
}

function div(css: string, text = ""): HTMLDivElement {
  const el = document.createElement("div");
  el.style.cssText = css;
  // Labels and values come from query results: never use innerHTML here.
  el.textContent = text;
  return el;
}

function panelCss(theme: string): string {
  // The design tokens of the app. Exported pages may have none.
  const [surface, text, border] =
    theme === "dark" ? ["#161b22", "#e6edf3", "#30363d"] : ["#fff", "#1a1a1a", "#ddd"];
  const colors =
    `background:color-mix(in srgb,var(--surface,${surface}) 92%,transparent);` +
    `color:var(--text,${text});border:1px solid var(--border,${border});`;
  return `${colors}position:absolute;z-index:3;border-radius:6px;padding:6px 8px;font-size:11px;line-height:1.45;`;
}

function buildLegend(spec: DeckSpec, theme: string): HTMLDivElement | null {
  const legend = div(
    `${panelCss(theme)}left:8px;bottom:8px;max-width:45%;max-height:60%;overflow:auto;`,
  );
  legend.dataset.mapLegend = "";
  for (const layer of spec.layers) {
    const column = colorColumn(layer);
    if (!column || !layer.data[column]) continue;
    legend.append(div("font-weight:600;", column));
    if (layer.domain) {
      const stops = RAMP.map((c) => `rgb(${c.join(",")})`).join(",");
      legend.append(
        div(`height:8px;min-width:120px;margin:3px 0;background:linear-gradient(90deg,${stops});`),
        div("", `${formatValue(layer.domain[0])} – ${formatValue(layer.domain[1])}`),
      );
      continue;
    }
    const entries = [...categoryColors(layer)];
    for (const [name, color] of entries.slice(0, MAX_LEGEND_ENTRIES)) {
      const item = div("display:flex;align-items:center;gap:5px;");
      const swatch = div("width:9px;height:9px;border-radius:2px;flex-shrink:0;");
      swatch.style.background = color;
      item.append(swatch, div("overflow-wrap:anywhere;", name));
      legend.append(item);
    }
    if (entries.length > MAX_LEGEND_ENTRIES) {
      legend.append(div("opacity:.7;", `+${entries.length - MAX_LEGEND_ENTRIES} more`));
    }
  }
  return legend.childElementCount ? legend : null;
}

/** Decode [x, y, dx, dy, ...] in hundredths of a degree into [lon, lat] points. */
export function decodeLine(encoded: number[]): Position[] {
  const points: Position[] = [];
  let [x, y] = [0, 0];
  for (let i = 0; i < encoded.length; i += 2) {
    x += encoded[i];
    y += encoded[i + 1];
    points.push([x / 100, y / 100]);
  }
  return points;
}

/** A map style that needs no requests: only a background, and outlines if given. */
export function localStyle(mode: "light" | "dark", outlines?: Outlines): StyleSpecification {
  if (!outlines) return { version: 8, sources: {}, layers: [] };
  const color = OUTLINE_COLORS[mode];
  const polygons = (encoded: number[][][]) => ({
    type: "geojson" as const,
    data: {
      type: "MultiPolygon" as const,
      coordinates: encoded.map((rings) => rings.map(decodeLine)),
    },
  });
  const lines = (encoded: number[][]) => ({
    type: "geojson" as const,
    data: { type: "MultiLineString" as const, coordinates: encoded.map(decodeLine) },
  });
  return {
    version: 8,
    sources: {
      land: polygons(outlines.land),
      lakes: polygons(outlines.lakes),
      countries: lines(outlines.countries),
      states: lines(outlines.states),
    },
    layers: [
      { id: "water", type: "background", paint: { "background-color": color.water } },
      { id: "land", type: "fill", source: "land", paint: { "fill-color": color.land } },
      { id: "lakes", type: "fill", source: "lakes", paint: { "fill-color": color.water } },
      {
        id: "states",
        type: "line",
        source: "states",
        paint: { "line-color": color.state, "line-width": 1 },
      },
      {
        id: "countries",
        type: "line",
        source: "countries",
        paint: { "line-color": color.country, "line-width": 1.2 },
      },
    ],
  };
}

/** Draw `spec` into `el`. Returns a function that removes the map. */
export function renderDeckMap(
  el: HTMLElement,
  spec: DeckSpec,
  theme: string,
  libs: DeckMapLibs,
  { streetBasemap = false }: MapOptions = {},
): () => void {
  const { layers, bounds, rows } = buildLayers(spec, libs);
  const mode = theme === "dark" ? "dark" : "light";
  const root = div("position:relative;width:100%;height:100%;overflow:hidden;");
  root.style.background = PLAIN_BACKGROUND[mode];
  const mapEl = div("position:absolute;inset:0;");
  root.append(mapEl);
  el.replaceChildren(root);

  const extruded = spec.layers.some((l) => l.type === "hexagon" && l.extruded === true);
  const view = spec.view ?? {};
  const center = position(view.lon, view.lat);
  const pitch = view.pitch ?? (extruded ? 45 : 0);
  const map = new libs.maplibregl.Map({
    container: mapEl,
    style: streetBasemap ? STREET_BASEMAPS[mode] : localStyle(mode, libs.outlines),
    center: center ?? [0, 20],
    zoom: view.zoom ?? (center ? 4 : 1),
    pitch,
    attributionControl: { compact: true },
  });
  if (!center && bounds) {
    map.fitBounds(bounds, { padding: 40, maxZoom: view.zoom ?? 12, animate: false, pitch });
  }
  map.addControl(new libs.maplibregl.NavigationControl({}), "top-right");

  // Offline, the street map can't load. The deck.gl layers don't depend on it, so
  // keep them on the local backdrop.
  let noticeShown = false;
  map.on("error", () => {
    if (noticeShown || !streetBasemap) return;
    noticeShown = true;
    const notice = div(`${panelCss(mode)}left:8px;top:8px;`, "Street map unavailable; showing outlines.");
    notice.dataset.mapNotice = "";
    root.append(notice);
    if (!map.isStyleLoaded()) {
      map.setStyle(localStyle(mode, libs.outlines));
    }
  });

  const tooltip = div(`${panelCss(mode)}pointer-events:none;display:none;max-width:280px;`);
  tooltip.dataset.mapTooltip = "";
  root.append(tooltip);
  const onHover = (info: PickingInfo): void => {
    const number = Number(info.layer?.id.replace("layer-", ""));
    const layer = spec.layers[number];
    const lines = layer ? tooltipLines(layer, rows[number], info) : [];
    tooltip.style.display = lines.length ? "block" : "none";
    if (!lines.length) return;
    tooltip.replaceChildren(...lines.map((line) => div("", line)));
    tooltip.style.left = `${Math.min(info.x + 12, Math.max(0, root.clientWidth - tooltip.offsetWidth - 4))}px`;
    tooltip.style.top = `${Math.min(info.y + 12, Math.max(0, root.clientHeight - tooltip.offsetHeight - 4))}px`;
  };

  const legend = buildLegend(spec, mode);
  if (legend) root.append(legend);

  // ponytail: an overlaid (not interleaved) deck.gl canvas, so layers draw even when
  // the basemap fails. Costs a second WebGL context per map; browsers allow about 16.
  const overlay = new libs.MapboxOverlay({ interleaved: false, layers, onHover, pickingRadius: 3 });
  map.addControl(overlay as never);

  return () => {
    map.remove(); // also removes the overlay
    root.remove();
  };
}
