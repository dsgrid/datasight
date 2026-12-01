/** Entry for the standalone renderer that export pages inline. */
import { renderDeckMap } from "../lib/map/renderDeckMap";

(globalThis as Record<string, unknown>).datasightRenderDeckMap = renderDeckMap;
