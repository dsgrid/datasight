<script lang="ts">
  import { sidebarStore } from "$lib/stores/sidebar.svelte";
  import { sessionStore } from "$lib/stores/session.svelte";
  import { schemaStore } from "$lib/stores/schema.svelte";
  import { chatStore } from "$lib/stores/chat.svelte";
  import { loadTimeseriesOverview } from "$lib/api/starters";
  import SidebarSection from "./SidebarSection.svelte";
  import SchemaInspector from "./SchemaInspector.svelte";
  import QueriesList from "./QueriesList.svelte";
  import RecipesList from "./RecipesList.svelte";
  import BookmarksList from "./BookmarksList.svelte";
  import ReportsList from "./ReportsList.svelte";
  import ConversationsList from "./ConversationsList.svelte";
  import MeasureEditor from "./MeasureEditor.svelte";
  import AddFilesInput from "./AddFilesInput.svelte";
  import { viewOwnerContent } from "$lib/api/saved";
  import { copyDashboard } from "$lib/api/dashboard";
  import { toastStore } from "$lib/stores/toast.svelte";

  async function handleCopyDashboard() {
    const owner = sidebarStore.viewOwner;
    try {
      await copyDashboard(owner);
      toastStore.show(`Copied ${owner}'s dashboard cards to your dashboard`, "success");
    } catch (e) {
      toastStore.show(e instanceof Error ? e.message : "Copy failed", "error");
    }
  }

  interface Props {
    onOpenMeasureEditor: () => void;
  }

  let { onOpenMeasureEditor }: Props = $props();

  let sidebarWidth = $state(300);
  let dragging = $state(false);
  let tsCheckRunning = $state(false);

  async function runTimeSeriesCheck() {
    tsCheckRunning = true;
    try {
      const table = schemaStore.selectedTable || undefined;
      const result = await loadTimeseriesOverview(table);
      if (result.overview) {
        chatStore.pushMessage({
          type: "starter_overview",
          kind: "timeseries",
          overview: result.overview,
        });
      }
    } catch {
      // failed silently
    } finally {
      tsCheckRunning = false;
    }
  }

  function startResize(e: MouseEvent) {
    e.preventDefault();
    dragging = true;

    function onMove(ev: MouseEvent) {
      sidebarWidth = Math.max(200, Math.min(ev.clientX, window.innerWidth * 0.6));
    }

    function onUp() {
      dragging = false;
      window.removeEventListener("mousemove", onMove);
      window.removeEventListener("mouseup", onUp);
    }

    window.addEventListener("mousemove", onMove);
    window.addEventListener("mouseup", onUp);
  }
</script>

<aside
  class="relative flex-shrink-0 border-r border-border
    flex flex-col overflow-hidden transition-[margin] duration-250 ease-in-out
    {dragging ? '!transition-none' : ''}"
  style="width: {sidebarWidth}px;
    margin-left: {sidebarStore.sidebarOpen ? 0 : -sidebarWidth}px;
    background: linear-gradient(180deg, color-mix(in srgb, var(--surface) 92%, var(--bg) 8%), var(--surface));"
>
  <!-- Content -->
  <div class="flex-1 overflow-y-auto overflow-x-hidden min-w-0 sidebar-scroll" style="padding: 8px 0;">
    {#if sessionStore.isEphemeralSession}
      <div style="padding: 8px 12px; border-bottom: 1px solid var(--border);">
        <AddFilesInput />
      </div>
    {/if}

    {#if sessionStore.hosted && sidebarStore.users.length > 1}
      <div
        class="text-text-secondary"
        style="padding: 8px 16px; border-bottom: 1px solid var(--border); font-size: 0.75rem;"
      >
        <label class="flex items-center" style="gap: 6px;">
          Saved content of
          <select
            class="flex-1 border border-border bg-bg text-text-primary"
            style="padding: 2px 4px; border-radius: 6px; font-size: 0.75rem;"
            value={sidebarStore.viewOwner}
            onchange={(e) => viewOwnerContent(e.currentTarget.value)}
          >
            <option value="">me</option>
            {#each sidebarStore.users.filter((u) => u !== sessionStore.user) as user (user)}
              <option value={user}>{user}</option>
            {/each}
          </select>
        </label>
        {#if sidebarStore.viewOwner}
          <div style="margin-top: 4px;">
            Read-only. Copy items to make them yours.
            <button
              class="text-teal hover:underline cursor-pointer"
              style="font-size: 0.75rem;"
              onclick={handleCopyDashboard}
            >
              Copy dashboard cards
            </button>
          </div>
        {/if}
      </div>
    {/if}

    <SidebarSection
      title="Tables"
      id="inspect-section"
      count={schemaStore.schemaData.length}
    >
      <SchemaInspector />
    </SidebarSection>

    {#if sessionStore.hasTimeSeries}
      <div style="padding: 6px 12px;">
        <button
          class="flex items-center w-full cursor-pointer transition-colors duration-100
            text-text-primary hover:text-teal"
          style="gap: 8px; padding: 8px 10px; border: 1px solid var(--border);
                 border-radius: 10px; background: color-mix(in srgb, var(--surface) 80%, var(--bg));
                 font-family: inherit; font-size: 0.8rem; font-weight: 500;"
          disabled={tsCheckRunning}
          onclick={runTimeSeriesCheck}
        >
          <span style="font-size: 0.85rem; line-height: 1;">&#9202;</span>
          {tsCheckRunning ? "Checking…" : "Check time series"}
        </button>
      </div>
    {/if}

    <SidebarSection
      title="Example Queries"
      id="queries-section"
      count={schemaStore.allQueries.length}
    >
      <QueriesList />
    </SidebarSection>

    <SidebarSection
      title="Recipes"
      id="recipes-section"
      count={schemaStore.recipesCache.length}
      defaultCollapsed={true}
    >
      <RecipesList />
    </SidebarSection>

    {#if !sessionStore.hosted}
    <SidebarSection
      title="Measures"
      id="measures-editor-section"
      count={sidebarStore.measureEditorCatalog.length}
      defaultCollapsed={true}
    >
      <MeasureEditor onOpenModal={onOpenMeasureEditor} />
    </SidebarSection>
    {/if}

    <SidebarSection
      title="Bookmarks"
      id="bookmarks-section"
      count={sidebarStore.bookmarksCache.length}
      defaultCollapsed={true}
    >
      <BookmarksList />
    </SidebarSection>

    <SidebarSection
      title="Reports"
      id="reports-section"
      count={sidebarStore.reportsCache.length}
      defaultCollapsed={true}
    >
      <ReportsList />
    </SidebarSection>

    <SidebarSection
      title="Conversations"
      id="conversations-section"
      count={sidebarStore.conversationsCache.length}
      defaultCollapsed={true}
    >
      <ConversationsList />
    </SidebarSection>
  </div>

  <!-- Resize handle -->
  <!-- svelte-ignore a11y_no_static_element_interactions -->
  <div
    class="absolute top-0 right-0 w-1 h-full cursor-col-resize
      hover:bg-teal transition-colors duration-150 z-10
      {dragging ? 'bg-teal' : ''}"
    onmousedown={startResize}
  ></div>
</aside>
