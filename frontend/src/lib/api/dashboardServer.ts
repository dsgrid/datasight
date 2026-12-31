/** The dashboard of the app: datasight's server saves it, runs its cards and exports it. */

import { fetchJson, postJson, deleteRequest } from "./client";
import { sessionStore } from "$lib/stores/session.svelte";
import { getCardColumns, hasCardColumns } from "$lib/stores/dashboard.svelte";
import {
  applyDashboardData,
  setDashboardHost,
  type DashboardData,
  type FilterValuesResponse,
  type RunCardResponse,
} from "./dashboard";

export async function loadDashboard(): Promise<DashboardData> {
  const data = await fetchJson<DashboardData>(
    `/api/dashboard?session_id=${encodeURIComponent(sessionStore.sessionId)}`,
  );
  applyDashboardData(data);
  return data;
}

setDashboardHost({
  async save(data) {
    await postJson("/api/dashboard", { ...data, session_id: sessionStore.sessionId });
  },

  async clear() {
    await deleteRequest("/api/dashboard");
  },

  runCard(item, filters) {
    return postJson<RunCardResponse>("/api/dashboard/run-card", {
      sql: item.sql,
      tool: item.tool || (item.type === "chart" ? "visualize_data" : "run_sql"),
      title: item.title || "Dashboard card",
      plotly_spec: item.plotly_spec,
      filters,
      allowed_columns: hasCardColumns(item) ? getCardColumns(item) : null,
    });
  },

  filterValues(column, data, allowedColumns) {
    return postJson<FilterValuesResponse>("/api/dashboard/filter-values", {
      column,
      items: data.items,
      filters: data.filters,
      allowed_columns: allowedColumns,
      limit: 100,
    });
  },

  async export(data) {
    const res = await fetch("/api/dashboard/export", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        ...data,
        columns: data.columns || 2,
        title: (data.title ?? "").trim(),
        filters: (data.filters ?? []).filter((f) => f.enabled !== false),
      }),
    });
    if (!res.ok) throw new Error(`HTTP ${res.status}`);
    return res.text();
  },
});
