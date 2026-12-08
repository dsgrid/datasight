<script lang="ts">
  import { chatStore } from "$lib/stores/chat.svelte";
  import { settingsStore } from "$lib/stores/settings.svelte";
  import { sendMessage } from "$lib/api/chat";
  import { handleEmacsKey } from "$lib/utils/emacs-keys";
  import { sessionStore } from "$lib/stores/session.svelte";
  import { sidebarStore } from "$lib/stores/sidebar.svelte";
  import { copyConversation, loadConversations } from "$lib/api/saved";
  import { switchConversation } from "$lib/utils/conversation";

  let copying = $state(false);

  async function handleCopyConversation() {
    copying = true;
    try {
      const newId = await copyConversation(sessionStore.sessionId);
      await switchConversation(newId);
      if (!sidebarStore.viewOwner) await loadConversations();
    } finally {
      copying = false;
    }
  }

  let inputValue = $state("");
  let textareaEl = $state<HTMLTextAreaElement | null>(null);

  const PROVIDER_LABELS: Record<string, string> = {
    anthropic: "Anthropic",
    ollama: "Ollama",
    openai: "OpenAI",
  };

  const llmLabel = $derived.by(() => {
    const cfg = settingsStore.llmConfig;
    if (!cfg) return null;
    const provider = PROVIDER_LABELS[cfg.provider] ?? cfg.provider;
    if (!cfg.model) return provider;
    return `${provider} · ${cfg.model}`;
  });

  function autoResize() {
    if (!textareaEl) return;
    textareaEl.style.height = "auto";
    textareaEl.style.height =
      Math.min(textareaEl.scrollHeight, window.innerHeight * 0.5) + "px";
  }

  function handleKeydown(e: KeyboardEvent) {
    if (e.key === "Enter" && !e.shiftKey) {
      e.preventDefault();
      handleSubmit();
      return;
    }
    if (textareaEl && handleEmacsKey(e, textareaEl)) return;
  }

  function handleSubmit() {
    const text = inputValue.trim();
    if (!text || chatStore.isBusy) return;
    inputValue = "";
    if (textareaEl) {
      textareaEl.style.height = "auto";
    }
    sendMessage(text);
  }

  function handleStop() {
    chatStore.stopGeneration();
  }

  /** Allow external code to send a message (e.g., suggestion/example clicks). */
  export function sendText(text: string) {
    if (chatStore.isBusy) return;
    sendMessage(text);
  }
</script>

<div class="shrink-0" style="padding: 12px 16px 16px; background: var(--bg); border-top: 1px solid var(--border);">
  {#if sessionStore.readOnlyOwner}
  <div
    class="flex items-center justify-center text-text-secondary"
    style="gap: 12px; padding: 12px 16px; border-radius: 16px; font-size: 0.85rem;
           border: 1px dashed var(--border);"
  >
    This conversation belongs to {sessionStore.readOnlyOwner}.
    <button
      class="bg-teal text-white font-medium cursor-pointer disabled:opacity-50"
      style="padding: 6px 14px; border: none; border-radius: 8px; font-size: 0.8rem;"
      disabled={copying}
      onclick={handleCopyConversation}
    >
      {copying ? "Copying..." : "Copy to continue"}
    </button>
  </div>
  {:else}
  <form
    class="flex items-end w-full transition-[border-color,box-shadow] duration-150
      focus-within:border-teal focus-within:shadow-[0_0_0_2px_rgba(21,168,168,0.15)]"
    style="gap: 8px; padding: 10px 10px 10px 16px; border-radius: 16px;
           background: color-mix(in srgb, var(--surface) 96%, var(--bg) 4%);
           border: 1px solid var(--border);
           box-shadow: 0 14px 30px rgba(2,61,96,0.08);"
    onsubmit={(e) => {
      e.preventDefault();
      handleSubmit();
    }}
  >
    <textarea
      bind:this={textareaEl}
      bind:value={inputValue}
      oninput={autoResize}
      onkeydown={handleKeydown}
      data-chat-input
      placeholder="Ask a question about your data..."
      rows="1"
      class="flex-1 bg-transparent text-text-primary resize-vertical
        focus:outline-none"
      style="font-size: 0.925rem; line-height: 1.5; max-height: 50vh; min-height: 24px;
             border: none; outline: none; font-family: inherit;"
    ></textarea>

    {#if chatStore.isStreaming}
      <button
        type="button"
        onclick={handleStop}
        class="flex items-center justify-center shrink-0 text-white cursor-pointer"
        style="width: 38px; height: 38px; border-radius: 8px; border: none;
               background: #dc3545; transition: background 0.15s;"
        title="Stop generating"
        onmouseenter={(e) => e.currentTarget.style.background = '#c82333'}
        onmouseleave={(e) => e.currentTarget.style.background = '#dc3545'}
      >
        <svg width="14" height="14" viewBox="0 0 16 16" fill="white"><rect x="4" y="4" width="8" height="8" rx="1" /></svg>
      </button>
    {:else}
      <button
        type="submit"
        disabled={!inputValue.trim()}
        class="flex items-center justify-center shrink-0 text-white cursor-pointer
          disabled:cursor-not-allowed disabled:opacity-50"
        style="width: 38px; height: 38px; border-radius: 8px; border: none;
               background: {inputValue.trim() ? 'var(--teal)' : 'var(--border)'};
               transition: background 0.15s;"
        title="Send message"
      >
        <svg width="18" height="18" viewBox="0 0 24 24" fill="white"><path d="M2.01 21L23 12 2.01 3 2 10l15 2-15 2z"/></svg>
      </button>
    {/if}
  </form>
  {/if}

  {#if llmLabel}
    <div
      class="text-text-secondary"
      style="margin-top: 6px; font-size: 0.68rem; text-align: center;
             letter-spacing: 0.02em;"
      title={settingsStore.llmConfig?.connected
        ? "LLM connected"
        : "LLM not connected"}
    >
      <span
        style="display: inline-block; width: 6px; height: 6px; border-radius: 50%;
               margin-right: 6px; vertical-align: middle;
               background: {settingsStore.llmConfig?.connected
                 ? 'var(--teal)'
                 : 'var(--orange)'};"
      ></span>
      {llmLabel}
    </div>
  {/if}
</div>
