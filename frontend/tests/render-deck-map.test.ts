import { describe, expect, it, vi } from "vitest";
import outlines from "$lib/map/outlines.json";
import {
  buildLayers,
  decodeLine,
  isDeckSpec,
  renderDeckMap,
  tooltipLines,
  type DeckLayerSpec,
  type DeckMapLibs,
  type DeckSpec,
} from "$lib/map/renderDeckMap";

type Props = Record<string, any>;

function fakeLibs() {
  const maps: FakeMap[] = [];
  const overlays: Props[] = [];
  class FakeMap {
    handlers: Record<string, () => void> = {};
    fitBounds = vi.fn();
    addControl = vi.fn();
    setStyle = vi.fn();
    remove = vi.fn();
    isStyleLoaded = () => false;
    constructor(public options: Props) {
      maps.push(this);
    }
    on(event: string, handler: () => void) {
      this.handlers[event] = handler;
    }
  }
  const layerClass = (kind: string) =>
    class {
      kind = kind;
      constructor(public props: Props) {}
    };
  const libs = {
    maplibregl: { Map: FakeMap, NavigationControl: class {} },
    MapboxOverlay: class {
      constructor(props: Props) {
        overlays.push(props);
      }
    },
    ScatterplotLayer: layerClass("scatter"),
    LineLayer: layerClass("line"),
    ArcLayer: layerClass("arc"),
    HexagonLayer: layerClass("hexagon"),
    GeoJsonLayer: layerClass("geojson"),
  } as unknown as DeckMapLibs;
  return { libs, maps, overlays };
}

const scatter: DeckLayerSpec = {
  type: "scatter",
  lat: "lat",
  lon: "lon",
  radius: "mw",
  color: "fuel",
  tooltip: ["fuel", "mw"],
  data: {
    lat: [40, null, 42, 95],
    lon: [-100, -101, -102, -103],
    mw: [100, 1, 25, 1],
    fuel: ["wind", "gas", "<b>solar</b>", "gas"],
  },
  length: 4,
  palette: { wind: "#0000ff", gas: "#00ff00" },
};

const spec: DeckSpec = {
  kind: "deck",
  layers: [
    scatter,
    {
      type: "line",
      source: ["x0", "y0"],
      target: ["x1", "y1"],
      color: "kv",
      domain: [100, 500],
      data: { x0: [-100], y0: [40], x1: [-90], y1: [41], kv: [500] },
      length: 1,
    },
    {
      type: "arc",
      source: ["x0", "y0"],
      target: ["x1", "y1"],
      data: { x0: [-100], y0: [40], x1: [-90], y1: [41] },
      length: 1,
    },
    {
      type: "hexagon",
      lat: "lat",
      lon: "lon",
      weight: "mwh",
      extruded: true,
      data: { lat: [40, 41], lon: [-100, -99], mwh: [5, null] },
      length: 2,
    },
    {
      type: "geojson",
      geometry: "geom",
      fill: "state",
      palette: { CO: "#ff0000" },
      data: { geom: ['{"type":"Point","coordinates":[-80,30]}', "not json"], state: ["CO", "UT"] },
      length: 2,
    },
  ],
};

describe("buildLayers", () => {
  const { layers, bounds, rows } = buildLayers(spec, fakeLibs().libs);
  const built = layers as unknown as { kind: string; props: Props }[];

  it("builds one layer of the right class per spec layer", () => {
    expect(built.map((l) => l.kind)).toEqual(["scatter", "line", "arc", "hexagon", "geojson"]);
  });

  it("drops rows without usable coordinates and keeps the others aligned", () => {
    const { data, getPosition, getFillColor, getRadius } = built[0].props;
    expect(data).toEqual({ length: 2 });
    expect(rows[0]).toEqual([0, 2]);
    const at = (index: number) => [undefined, { index }] as const;
    expect([getPosition(...at(0)), getPosition(...at(1))]).toEqual([
      [-100, 40],
      [-102, 42],
    ]);
    expect(getFillColor(...at(0)).slice(0, 3)).toEqual([0, 0, 255]);
    // Area scale: a quarter of the value is half of the radius range.
    expect(getRadius(...at(0))).toBeCloseTo(24);
    expect(getRadius(...at(1))).toBeCloseTo(3 + 21 / 2);
  });

  it("maps segments, numeric color, weights and geometry", () => {
    const first = [undefined, { index: 0 }] as const;
    const second = [undefined, { index: 1 }] as const;
    expect(built[1].props.getSourcePosition(...first)).toEqual([-100, 40]);
    expect(built[1].props.getTargetPosition(...first)).toEqual([-90, 41]);
    expect(built[1].props.getColor(...first)).toEqual([253, 231, 37]);
    expect([first, second].map((a) => built[3].props.getElevationWeight(...a))).toEqual([5, 0]);
    expect(built[4].props.data).toHaveLength(1);
    expect(built[4].props.getFillColor(built[4].props.data[0]).slice(0, 3)).toEqual([255, 0, 0]);
  });

  it("covers every layer with the bounds", () => {
    expect(bounds).toEqual([-102, 30, -80, 42]);
  });
});

describe("tooltipLines", () => {
  it("reads the hovered row, and the bin of a hexagon", () => {
    expect(tooltipLines(scatter, [0, 2], { index: 1 })).toEqual(["fuel: <b>solar</b>", "mw: 25"]);
    expect(tooltipLines(spec.layers[3], [0, 1], { index: 0, object: { count: 2, colorValue: 5 } })).toEqual([
      "count: 2",
      "mwh: 5",
    ]);
    expect(tooltipLines(scatter, [0, 2], { index: -1 })).toEqual([]);
  });
});

describe("renderDeckMap", () => {
  it("shows data as text, falls back without a street map, and cleans up", () => {
    const { libs, maps, overlays } = fakeLibs();
    const el = document.createElement("div");
    const cleanup = renderDeckMap(el, spec, "dark", libs, { streetBasemap: true });

    expect(maps[0].options.style).toContain("dark-matter");
    expect(maps[0].options.pitch).toBe(45); // an extruded layer tilts the map
    expect(maps[0].fitBounds).toHaveBeenCalledOnce();

    overlays[0].onHover({ index: 1, layer: { id: "layer-0" }, x: 1, y: 1 });
    const tooltip = el.querySelector<HTMLElement>("[data-map-tooltip]")!;
    expect(tooltip.style.display).toBe("block");
    expect(tooltip.textContent).toContain("<b>solar</b>");
    expect(el.querySelector("b")).toBeNull();
    expect(el.querySelector("[data-map-legend]")!.textContent).toContain("wind");

    maps[0].handlers.error();
    maps[0].handlers.error();
    expect(el.querySelectorAll("[data-map-notice]")).toHaveLength(1);
    expect(maps[0].setStyle).toHaveBeenCalledOnce();

    cleanup();
    expect(maps[0].remove).toHaveBeenCalledOnce();
    expect(el.childElementCount).toBe(0);
  });

  it("needs no third-party requests by default", () => {
    const { libs, maps } = fakeLibs();
    const el = document.createElement("div");
    renderDeckMap(el, spec, "light", { ...libs, outlines });
    const { style } = maps[0].options;
    expect(Object.keys(style.sources)).toEqual(["land", "lakes", "countries", "states"]);
    expect(JSON.stringify(style)).not.toContain("://");
    expect(style.sprite).toBeUndefined();
    expect(style.glyphs).toBeUndefined();
    maps[0].handlers.error();
    expect(el.querySelector("[data-map-notice]")).toBeNull();
  });

  it("decodes outlines within the world", () => {
    expect(decodeLine([-10000, 4000, 3, -5])).toEqual([
      [-100, 40],
      [-99.97, 39.95],
    ]);
    const points = [
      ...outlines.land.flat(),
      ...outlines.lakes.flat(),
      ...outlines.countries,
      ...outlines.states,
    ].flatMap(decodeLine);
    expect(points.length).toBeGreaterThan(10000);
    expect(points.every(([x, y]) => Math.abs(x) <= 180 && Math.abs(y) <= 90)).toBe(true);
  });

  it("uses an explicit view instead of fitting the data", () => {
    const { libs, maps } = fakeLibs();
    renderDeckMap(
      document.createElement("div"),
      { ...spec, view: { lat: 40, lon: -100, zoom: 3.5, pitch: 0 } },
      "light",
      libs,
    );
    expect(maps[0].options).toMatchObject({ center: [-100, 40], zoom: 3.5, pitch: 0 });
    expect(maps[0].fitBounds).not.toHaveBeenCalled();
  });
});

it("isDeckSpec accepts only map specs", () => {
  expect(isDeckSpec(spec)).toBe(true);
  expect(isDeckSpec({ data: [] })).toBe(false);
  expect(isDeckSpec(null)).toBe(false);
});
