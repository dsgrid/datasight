<script lang="ts">
  import { describeDifferences } from "$lib/api/chat";
  import { chatStore } from "$lib/stores/chat.svelte";
  import { renderMarkdown } from "$lib/utils/markdown";

  interface Props {
    turnId: string;
    sameResult: boolean;
    note?: string;
    differences?: string;
  }

  let { turnId, sameResult, note, differences }: Props = $props();
  let loading = $state(false);
  let error = $state("");

  async function explain() {
    loading = true;
    error = "";
    try {
      const text = await describeDifferences(turnId);
      // Keep it on the message so it stays when the list re-renders. Found by
      // turn id: the list may be another conversation's by the time this returns.
      chatStore.messages = chatStore.messages.map((m) =>
        m.type === "second_opinion" && m.turnId === turnId ? { ...m, differences: text } : m,
      );
    } catch (err) {
      error = err instanceof Error ? err.message : String(err);
    } finally {
      loading = false;
    }
  }
</script>

<div class="mb-4 text-sm">
  {#if sameResult}
    <div class="text-teal">✓ Same result as the first answer</div>
    {#if note}
      <div class="text-xs text-text-secondary" style="margin-top: 2px;">
        After allowing for: {note}. Check that the units match.
      </div>
    {/if}
  {:else if differences}
    <div class="text-xs text-text-secondary" style="margin-bottom: 4px;">
      How the answers differ
    </div>
    <div class="prose prose-sm max-w-none border border-border rounded-lg" style="padding: 8px 12px;">
      {@html renderMarkdown(differences)}
    </div>
  {:else}
    <button
      onclick={explain}
      disabled={loading}
      title="Ask the second-opinion model to list how the two queries and results differ"
      class="text-xs border border-border bg-surface text-text-secondary cursor-pointer
        hover:border-teal hover:text-teal transition-colors disabled:opacity-50"
      style="padding: 4px 10px; border-radius: 6px; font-family: inherit;"
    >
      {loading ? "Comparing..." : "What's different?"}
    </button>
    {#if error}
      <div class="text-xs text-red-500" style="margin-top: 4px;">{error}</div>
    {/if}
  {/if}
</div>
