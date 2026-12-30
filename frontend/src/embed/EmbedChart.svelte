<script lang="ts">
  import { isDeckSpec } from "$lib/map/renderDeckMap";
  import DeckMap from "$lib/components/DeckMap.svelte";
  import PlotlyChart from "$lib/components/PlotlyChart.svelte";

  let { spec }: { spec: unknown } = $props();

  // The host page sizes the element, and this fills it.
  const className = "w-full h-full border border-border bg-surface";
</script>

{#if isDeckSpec(spec)}
  <DeckMap {spec} {className} />
{:else}
  <PlotlyChart plotlySpec={spec} {className} />
{/if}
