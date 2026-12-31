<script lang="ts">
  import DashboardGrid from "$lib/components/DashboardGrid.svelte";
  import DashboardToolbar from "$lib/components/DashboardToolbar.svelte";
  import Toast from "$lib/components/Toast.svelte";
  import { dashboardStore } from "$lib/stores/dashboard.svelte";

  let filters = $derived(dashboardStore.filters.filter((f) => f.enabled !== false));
</script>

<div class="flex flex-col">
  {#if dashboardStore.readonly}
    <div style="padding: 14px 22px;">
      {#if dashboardStore.title}
        <h1 class="text-xl font-semibold text-text-primary">{dashboardStore.title}</h1>
      {/if}
      {#if filters.length > 0}
        <p class="mt-1 text-xs text-text-secondary" data-filters>
          Filters: {filters
            .map((f) => `${f.column} ${f.operator} ${String(f.value)}`)
            .join("; ")}
        </p>
      {/if}
    </div>
  {:else}
    <DashboardToolbar />
  {/if}
  <DashboardGrid />
  <Toast />
</div>
