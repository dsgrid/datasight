import type { DeckMapLibs } from "./renderDeckMap";

let libs: Promise<DeckMapLibs> | null = null;

/** Load deck.gl and MapLibre on first use, so they stay out of the main bundle. */
export function loadMapLibs(): Promise<DeckMapLibs> {
  libs ??= Promise.all([
    import("maplibre-gl"),
    import("maplibre-gl/dist/maplibre-gl-worker.mjs?url"),
    import("@deck.gl/mapbox"),
    import("@deck.gl/layers"),
    import("@deck.gl/aggregation-layers"),
    import("./outlines.json"),
    import("maplibre-gl/dist/maplibre-gl.css"),
  ])
    .then(([maplibregl, worker, mapbox, layers, aggregation, outlines]) => {
      maplibregl.setWorkerUrl(worker.default);
      return {
        maplibregl,
        MapboxOverlay: mapbox.MapboxOverlay,
        ScatterplotLayer: layers.ScatterplotLayer,
        LineLayer: layers.LineLayer,
        ArcLayer: layers.ArcLayer,
        GeoJsonLayer: layers.GeoJsonLayer,
        HexagonLayer: aggregation.HexagonLayer,
        outlines: outlines.default,
      };
    })
    .catch((error) => {
      libs = null; // allow a retry
      throw error;
    });
  return libs;
}
