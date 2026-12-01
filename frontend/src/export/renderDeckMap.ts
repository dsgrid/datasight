/** Entry for the standalone renderer that export pages inline. */
// Raw text: the library build does not minify, and would triple the size of the JSON.
import outlinesJson from "../lib/map/outlines.json?raw";
import {
  renderDeckMap,
  type DeckMapLibs,
  type DeckSpec,
  type MapOptions,
  type Outlines,
} from "../lib/map/renderDeckMap";

const outlines = JSON.parse(outlinesJson) as Outlines;

(globalThis as Record<string, unknown>).datasightRenderDeckMap = (
  el: HTMLElement,
  spec: DeckSpec,
  theme: string,
  libs: DeckMapLibs,
  options?: MapOptions,
) => renderDeckMap(el, spec, theme, { ...libs, outlines }, options);
