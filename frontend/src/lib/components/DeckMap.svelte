<script lang="ts">
  import { tick } from "svelte";
  import { loadMapLibs } from "$lib/map/loadLibs";
  import { settingsStore } from "$lib/stores/settings.svelte";
  import { renderDeckMap, type DeckSpec } from "$lib/map/renderDeckMap";

  interface Props {
    spec: DeckSpec;
    className?: string;
  }

  let { spec, className = "w-full h-[480px] border border-border bg-surface" }: Props = $props();

  let mapEl = $state<HTMLDivElement | null>(null);
  let renderError = $state("");
  let isRendering = $state(true);

  $effect(() => {
    const el = mapEl;
    const activeSpec = spec;
    const streetBasemap = settingsStore.streetBasemap;
    if (!el) return;

    let cancelled = false;
    let cleanup: (() => void) | null = null;

    async function render() {
      try {
        const libs = await loadMapLibs();
        await tick();
        if (cancelled || !el) return;
        cleanup?.();
        const theme = document.documentElement.getAttribute("data-theme") || "light";
        cleanup = renderDeckMap(el, $state.snapshot(activeSpec) as DeckSpec, theme, libs, {
          streetBasemap,
        });
        renderError = "";
      } catch (error) {
        renderError = error instanceof Error ? error.message : String(error);
      } finally {
        isRendering = false;
      }
    }

    void render();
    const themeObserver = new MutationObserver(() => void render());
    themeObserver.observe(document.documentElement, {
      attributes: true,
      attributeFilter: ["data-theme"],
    });

    return () => {
      cancelled = true;
      themeObserver.disconnect();
      cleanup?.();
    };
  });
</script>

<div class="relative {className}" data-deck-map>
  <div bind:this={mapEl} class="w-full h-full min-h-[300px]"></div>
  {#if isRendering}
    <div class="absolute inset-0 flex items-center justify-center bg-surface/80 p-4 text-center">
      <div class="text-xs text-text-secondary">Rendering map...</div>
    </div>
  {/if}
  {#if renderError}
    <div class="absolute inset-0 flex items-center justify-center bg-surface/95 p-4 text-center">
      <div>
        <div class="text-xs font-medium text-red-600">Map render failed</div>
        <div class="mt-1 text-[11px] text-text-secondary break-words">{renderError}</div>
      </div>
    </div>
  {/if}
</div>
