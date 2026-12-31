/** What a dashboard asks of whoever hosts it: datasight's server, or the page that embeds it. */

import {
  dashboardStore,
  filtersForCard,
  getAllCardColumns,
  hasCardColumns,
} from "$lib/stores/dashboard.svelte";
import type { DashboardFilter, DashboardItem } from "$lib/stores/dashboard.svelte";

export interface DashboardData {
  items: DashboardItem[];
  columns: number;
  filters?: DashboardFilter[];
  title?: string;
}

export interface RunCardResponse {
  ok: boolean;
  html?: string;
  type?: "chart" | "table";
  title?: string;
  meta?: Record<string, unknown>;
  sql?: string;
  plotly_spec?: unknown;
  error?: string;
}

export interface FilterValuesResponse {
  ok: boolean;
  values: unknown[];
  limit?: number;
  error?: string;
}

export interface DashboardHost {
  save(data: DashboardData): Promise<void>;
  /** Without it, a cleared dashboard is saved as an empty one. */
  clear?(): Promise<void>;
  /** Run the card's SQL with these filters, all of which apply to it. */
  runCard(item: DashboardItem, filters: DashboardFilter[]): Promise<RunCardResponse>;
  /** Values of a result column, for the filter field. */
  filterValues?(
    column: string,
    data: DashboardData,
    allowedColumns: string[],
  ): Promise<FilterValuesResponse>;
  /** The dashboard as an HTML page. */
  export?(data: DashboardData): Promise<string>;
}

let host: DashboardHost | null = null;
/** The run that counts. A newer one, another dashboard or another host ends those before. */
let currentRun = 0;

/** Without a host, a dashboard can only be read. */
export function setDashboardHost(value: DashboardHost | null): void {
  host = value;
  currentRun++;
  dashboardStore.readonly = value === null;
  dashboardStore.canExport = Boolean(value?.export);
}

export function applyDashboardData(data: DashboardData): void {
  currentRun++;
  dashboardStore.pinnedItems = data.items;
  dashboardStore.columns = data.columns;
  dashboardStore.filters = (data.filters || []).map((f) => ({
    ...f,
    scope: f.scope ?? { type: "all" },
  }));
  dashboardStore.title = data.title ?? "";
  dashboardStore.fullscreenCardId = null;
  dashboardStore.selectedCardIdx = -1;
  // Set ID counter to max existing ID
  const maxId = data.items.reduce((max, item) => Math.max(max, item.id), 0);
  dashboardStore.pinnedIdCounter = maxId;
}

export function dashboardData(): DashboardData {
  return {
    items: dashboardStore.pinnedItems,
    columns: dashboardStore.columns,
    filters: dashboardStore.filters,
    title: dashboardStore.title,
  };
}

export async function saveDashboard(): Promise<void> {
  await host?.save(dashboardData());
}

export async function clearDashboard(): Promise<void> {
  if (host?.clear) await host.clear();
  dashboardStore.clear();
  if (host && !host.clear) await saveDashboard();
}

export async function exportDashboard(): Promise<string> {
  if (!host?.export) throw new Error("This dashboard cannot be exported");
  return host.export(dashboardData());
}

/**
 * The columns of a card that has never run are unknown, so a filter may not fit it. If it
 * fails, run it without filters, and then with those that do fit.
 */
async function runCard(
  from: DashboardHost,
  item: DashboardItem,
  filters: DashboardFilter[],
): Promise<RunCardResponse> {
  const applied = filtersForCard(item, filters);
  const result = await from.runCard(item, applied);
  if (result.ok || applied.length === 0 || hasCardColumns(item)) return result;
  const bare = await from.runCard(item, []);
  if (!bare.ok) return result;
  const known = {
    ...item,
    source_meta: { question: "", resultType: item.type, meta: bare.meta },
  };
  const fitting = filtersForCard(known, filters);
  if (fitting.length === applied.length) return result;
  return fitting.length > 0 ? from.runCard(item, fitting) : bare;
}

/** Run the cards again. Only those that have never run if `missing`, which saves nothing. */
export async function rerunDashboardCards(
  filters: DashboardFilter[] = dashboardStore.filters,
  { missing = false } = {},
): Promise<void> {
  if (!host) return;
  const from = host;
  const run = ++currentRun;
  const items = dashboardStore.pinnedItems;
  for (const item of items) {
    if (!item.sql || (item.type !== "chart" && item.type !== "table")) continue;
    if (missing && (item.html !== undefined || item.render_plotly_spec !== undefined)) continue;
    const result = await runCard(from, item, filters);
    if (run !== currentRun) return;
    if (!result.html && !result.plotly_spec && !result.meta) continue;
    // A successful run with nothing to draw (no rows) clears the old drawing; a
    // failed one keeps it. null, unlike undefined, survives saving.
    dashboardStore.updateItem(item.id, {
      html: result.html ?? (result.ok ? "" : item.html),
      render_plotly_spec: result.ok
        ? (result.plotly_spec ?? null)
        : item.render_plotly_spec,
      plotly_spec: item.plotly_spec ?? result.plotly_spec,
      source_meta: {
        question: item.source_meta?.question || "",
        resultType: item.type,
        meta: result.meta,
      },
    });
  }
  if (!missing) await saveDashboard();
}

export async function loadDashboardFilterValues(
  column: string,
): Promise<FilterValuesResponse> {
  if (!host?.filterValues) return { ok: true, values: [] };
  const data = dashboardData();
  return host.filterValues(column, data, getAllCardColumns(data.items));
}
