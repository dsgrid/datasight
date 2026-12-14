/** SSE-based chat streaming. */

import { chatStore } from "$lib/stores/chat.svelte";
import { dashboardStore } from "$lib/stores/dashboard.svelte";
import { queriesStore } from "$lib/stores/queries.svelte";
import { sessionStore } from "$lib/stores/session.svelte";
import { settingsStore } from "$lib/stores/settings.svelte";
import type { ProvenanceData, ToolMeta } from "$lib/stores/chat.svelte";
import type { PlotlySpecRef } from "$lib/types/plotly";
import { toastStore } from "$lib/stores/toast.svelte";

export type SSEEventType =
  | "tool_start"
  | "tool_result"
  | "tool_done"
  | "token"
  | "done"
  | "provenance"
  | "second_opinion"
  | "suggestions"
  | "sql_confirm"
  | "sql_rejected"
  | "explanation_done"
  | "queued"
  | "error";

interface ToolStartData {
  tool: string;
  input?: { sql?: string; plotly_spec?: unknown };
}

interface ToolResultData {
  type: "chart" | "table";
  html: string;
  title?: string;
  plotly_spec?: unknown;
  plotlySpec?: unknown;
  plotly_spec_ref?: PlotlySpecRef;
  plotlySpecRef?: PlotlySpecRef;
}

interface ToolDoneData {
  sql?: string;
  formatted_sql?: string;
  execution_time_ms?: number;
  row_count?: number;
  column_count?: number;
  columns?: string[];
  error?: string;
  validation?: {
    status: string;
    errors: string[];
  };
  turn_id?: string;
}

interface TokenData {
  text: string;
}

interface DoneData {
  estimated_cost?: number;
}

interface SuggestionsData {
  suggestions: string[];
}

interface SqlConfirmData {
  sql: string;
  request_id: string;
}

interface ErrorData {
  error: string;
}

interface QueuedData {
  position: number;
}

type SSEData =
  | ToolStartData
  | ToolResultData
  | ToolDoneData
  | TokenData
  | DoneData
  | ProvenanceData
  | SuggestionsData
  | SqlConfirmData
  | QueuedData
  | ErrorData;

function isPlotlySpecRef(value: unknown): value is PlotlySpecRef {
  if (!value || typeof value !== "object" || Array.isArray(value)) return false;
  const ref = value as Partial<PlotlySpecRef>;
  return typeof ref.session_id === "string" && typeof ref.event_index === "number";
}

export async function loadPlotlySpec(ref: PlotlySpecRef): Promise<unknown> {
  const resp = await fetch(
    `/api/conversations/${encodeURIComponent(ref.session_id)}/events/${encodeURIComponent(String(ref.event_index))}/plotly-spec`,
  );
  if (!resp.ok) throw new Error(`Plotly spec fetch failed: ${resp.status}`);
  const data = (await resp.json()) as { plotly_spec?: unknown; plotlySpec?: unknown };
  return data.plotly_spec ?? data.plotlySpec;
}

function hydrateToolResultPlotlySpec(messageIndex: number, ref: PlotlySpecRef): void {
  void loadPlotlySpec(ref)
    .then((plotlySpec) => {
      if (!plotlySpec) return;
      const messages = [...chatStore.messages];
      const message = messages[messageIndex];
      if (message?.type !== "tool_result") return;
      messages[messageIndex] = { ...message, plotlySpec };
      chatStore.messages = messages;
    })
    .catch((error) => {
      console.error("Failed to load Plotly spec:", error);
    });
}

function handleSSEEvent(eventType: SSEEventType, data: SSEData): void {
  switch (eventType) {
    case "tool_start": {
      const d = data as ToolStartData;
      chatStore.lastToolName = d.tool || "";
      chatStore.lastPlotlySpec = d.input?.plotly_spec ?? null;
      if (d.input?.sql) {
        chatStore.lastSql = d.input.sql;
      }
      chatStore.pushMessage({
        type: "tool_start",
        tool: d.tool,
        sql: d.input?.sql,
        plotlySpec: d.input?.plotly_spec,
      });
      break;
    }

    case "tool_result": {
      const d = data as ToolResultData;
      const plotlySpec = d.plotly_spec ?? d.plotlySpec;
      const plotlySpecRef = d.plotly_spec_ref ?? d.plotlySpecRef;
      const ref = isPlotlySpecRef(plotlySpecRef) ? plotlySpecRef : undefined;
      chatStore.pushMessage({
        type: "tool_result",
        resultType: d.type,
        html: d.html,
        title: d.title,
        plotlySpec,
        plotlySpecRef: ref,
      });
      if (!plotlySpec && ref) {
        hydrateToolResultPlotlySpec(chatStore.messages.length - 1, ref);
      }
      break;
    }

    case "tool_done": {
      const d = data as ToolDoneData;
      const meta: ToolMeta = {
        sql: d.sql || chatStore.lastSql,
        formatted_sql: d.formatted_sql,
        tool: chatStore.lastToolName,
        execution_time_ms: d.execution_time_ms,
        row_count: d.row_count,
        column_count: d.column_count,
        columns: d.columns,
        error: d.error,
        validation: d.validation,
        turn_id: d.turn_id,
      };
      chatStore.lastToolMeta = meta;
      chatStore.pushMessage({ type: "tool_done", meta });

      // Add to query history
      queriesStore.addQuery({
        tool: meta.tool,
        sql: meta.sql,
        formatted_sql: meta.formatted_sql,
        timestamp: new Date().toISOString(),
        execution_time_ms: meta.execution_time_ms,
        row_count: meta.row_count,
        column_count: meta.column_count,
        error: meta.error,
      });
      break;
    }

    case "token": {
      const d = data as TokenData;
      chatStore.currentAssistantText += d.text;
      // Only push a new assistant_message event if we haven't started one
      const last = chatStore.messages[chatStore.messages.length - 1];
      if (last?.type === "assistant_message") {
        // Update in place — Svelte reactivity will pick up the currentAssistantText change
      } else {
        chatStore.pushMessage({
          type: "assistant_message",
          content: "",
        });
      }
      break;
    }

    case "explanation_done":
      // Finalize the current assistant text so the next tool result appears separately
      if (chatStore.currentAssistantText) {
        // Update the last assistant message with final content
        const msgs = [...chatStore.messages];
        for (let i = msgs.length - 1; i >= 0; i--) {
          if (msgs[i].type === "assistant_message") {
            msgs[i] = {
              type: "assistant_message",
              content: chatStore.currentAssistantText,
            };
            break;
          }
        }
        chatStore.messages = msgs;
        chatStore.currentAssistantText = "";
      }
      break;

    case "done": {
      const d = data as DoneData;
      // Finalize assistant text
      if (chatStore.currentAssistantText) {
        const msgs = [...chatStore.messages];
        for (let i = msgs.length - 1; i >= 0; i--) {
          if (msgs[i].type === "assistant_message") {
            msgs[i] = {
              type: "assistant_message",
              content: chatStore.currentAssistantText,
            };
            break;
          }
        }
        chatStore.messages = msgs;

        // Extract clarify options if enabled
        if (settingsStore.clarifySql) {
          const options = extractClarifyOptions(chatStore.currentAssistantText);
          if (options.length >= 2) {
            chatStore.pushMessage({ type: "clarify_options", options });
          }
        }
        chatStore.currentAssistantText = "";
      }

      if (d.estimated_cost != null) {
        queriesStore.addCost(d.estimated_cost);
      }
      break;
    }

    case "provenance": {
      chatStore.pushMessage({
        type: "provenance",
        provenance: data as ProvenanceData,
      });
      break;
    }

    case "second_opinion": {
      const d = data as { turn_id: string; same_result: boolean; note?: string };
      chatStore.pushMessage({
        type: "second_opinion",
        turnId: d.turn_id,
        sameResult: d.same_result,
        ...(d.note ? { note: d.note } : {}),
      });
      break;
    }

    case "suggestions": {
      const d = data as SuggestionsData;
      if (d.suggestions?.length) {
        chatStore.pushMessage({ type: "suggestions", suggestions: d.suggestions });
      }
      break;
    }

    case "sql_confirm": {
      const d = data as SqlConfirmData;
      chatStore.pushMessage({
        type: "sql_confirm",
        sql: d.sql,
        requestId: d.request_id,
      });
      break;
    }

    case "sql_rejected":
      // Visual feedback handled by the SqlConfirmDialog component
      break;

    case "queued":
      showQueued(data as QueuedData);
      break;

    case "error": {
      const d = data as ErrorData;
      chatStore.pushMessage({ type: "error", error: d.error });
      break;
    }
  }
}

/** Hosted server at capacity: the turn waits for a free slot. */
export function showQueued({ position }: QueuedData): void {
  toastStore.show(`Server busy: your question is number ${position} in line.`);
}

/** Show a hosted-mode refusal (HTTP 429: a turn already running, per-minute
 *  limit or daily budget) as a chat error; returns whether ``resp`` was one. */
export async function showRefusal(resp: Response): Promise<boolean> {
  if (resp.status !== 429) return false;
  const detail = (await resp.json().catch(() => null)) as { error?: string } | null;
  chatStore.messages = chatStore.messages.filter((m) => m.type !== "typing");
  chatStore.pushMessage({
    type: "error",
    error: detail?.error ?? "Too many requests. Try again shortly.",
  });
  return true;
}

/**
 * Ask the second-opinion model how its answer differs from the first one.
 */
export async function describeDifferences(turnId: string): Promise<string> {
  const resp = await fetch("/api/second-opinion/differences", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ session_id: sessionStore.sessionId, turn_id: turnId }),
  });
  if (!resp.ok) {
    const detail = (await resp.json().catch(() => null)) as {
      error?: string;
      detail?: string;
    } | null;
    throw new Error(detail?.error ?? detail?.detail ?? `Request failed: ${resp.status}`);
  }
  // One event, after an optional "queued" event in hosted mode.
  for (const block of (await resp.text()).split("\n\n")) {
    const event = block.match(/^event: (.*)$/m)?.[1];
    const data = block.match(/^data: (.*)$/m)?.[1];
    if (!event || !data) continue;
    const parsed = JSON.parse(data) as { text?: string; error?: string };
    if (event === "differences") return parsed.text ?? "";
    if (event === "error") throw new Error(parsed.error ?? "Request failed");
  }
  throw new Error("No answer from the second-opinion model");
}

export interface SendMessageOptions {
  /** When provided, the server drops turn N and everything after it before
   *  running this prompt. Used by the edit-and-replay flow so the first call
   *  truncates atomically with the new prompt. */
  truncateBeforeTurn?: number;
  /** Re-ask the latest question of the second-opinion model (named here for display). */
  secondOpinionModel?: string;
}

/**
 * Send a chat message and process the SSE stream.
 */
export async function sendMessage(
  text: string,
  options: SendMessageOptions = {},
): Promise<void> {
  if (dashboardStore.currentView !== "chat") {
    dashboardStore.currentView = "chat";
  }
  chatStore.pushMessage(
    options.secondOpinionModel
      ? { type: "user_message", content: text, model: options.secondOpinionModel }
      : { type: "user_message", content: text },
  );
  chatStore.isStreaming = true;
  chatStore.currentAssistantText = "";

  const controller = new AbortController();
  chatStore.abortController = controller;

  // Show typing indicator
  chatStore.pushMessage({ type: "typing" });

  const body: Record<string, unknown> = {
    message: text,
    session_id: sessionStore.sessionId,
  };
  if (options.truncateBeforeTurn !== undefined) {
    body.truncate_before_turn = options.truncateBeforeTurn;
  }
  if (options.secondOpinionModel) {
    body.second_opinion = true;
  }

  try {
    const resp = await fetch("/api/chat", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
      signal: controller.signal,
    });

    if (await showRefusal(resp)) {
      chatStore.isStreaming = false;
      chatStore.abortController = null;
      return;
    }
    if (!resp.ok) throw new Error(`Chat API error: ${resp.status}`);

    const reader = resp.body!.getReader();
    const decoder = new TextDecoder();
    let buffer = "";
    let typingRemoved = false;

    while (true) {
      const { done, value } = await reader.read();
      if (done) break;

      buffer += decoder.decode(value, { stream: true });
      const lines = buffer.split("\n");
      buffer = lines.pop()!;

      let eventType: SSEEventType | "" = "";
      for (const line of lines) {
        if (line.startsWith("event: ")) {
          eventType = line.slice(7).trim() as SSEEventType;
        } else if (line.startsWith("data: ")) {
          if (!typingRemoved && eventType !== "queued") {
            // Remove typing indicator
            chatStore.messages = chatStore.messages.filter(
              (m) => m.type !== "typing",
            );
            typingRemoved = true;
          }
          try {
            const data = JSON.parse(line.slice(6)) as SSEData;
            if (eventType) handleSSEEvent(eventType, data);
          } catch {
            console.error("Failed to parse SSE data:", line);
          }
          eventType = "";
        }
      }
    }

    if (!typingRemoved) {
      chatStore.messages = chatStore.messages.filter(
        (m) => m.type !== "typing",
      );
    }
  } catch (err) {
    // Remove typing indicator
    chatStore.messages = chatStore.messages.filter((m) => m.type !== "typing");

    if (err instanceof Error && err.name === "AbortError") {
      chatStore.pushMessage({
        type: "assistant_message",
        content: "Generation stopped.",
      });
    } else {
      console.error("Stream error:", err);
      chatStore.pushMessage({
        type: "error",
        error: "Connection error. Please try again.",
      });
    }
  }

  chatStore.isStreaming = false;
  chatStore.abortController = null;
}

/**
 * Respond to a SQL confirmation dialog.
 */
export async function respondSqlConfirm(
  requestId: string,
  action: "approve" | "edit" | "reject",
  sql: string,
): Promise<void> {
  try {
    await fetch(`/api/sql-confirm/${requestId}`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ action, sql }),
    });
  } catch (e) {
    console.error("Failed to confirm SQL:", e);
  }
}

/**
 * Replay the conversation from an edited turn forward. Drops the edited turn
 * and every turn after it (server-side and locally), then re-sends the new
 * prompt followed by the originals at later turns. Stops if any replayed turn
 * errors or is aborted by the user.
 */
export async function replayFromEdit(
  truncateBeforeTurn: number,
  editedPrompt: string,
  subsequentPrompts: (string | { content: string; model?: string })[],
): Promise<void> {
  // Hold isReplaying for the whole sequence so user input, summarize, and
  // further edits can't interleave between turns while sendMessage briefly
  // toggles isStreaming false.
  chatStore.isReplaying = true;
  try {
    await sendMessage(editedPrompt, { truncateBeforeTurn });
    if (replayShouldStop()) return;
    let question = editedPrompt;
    for (const prompt of subsequentPrompts) {
      const { content, model } = typeof prompt === "string" ? { content: prompt } : prompt;
      if (!model) {
        await sendMessage((question = content));
      } else {
        // A second opinion is re-asked as one. The server re-asks the latest
        // question (maybe the edited one) of the model configured now, so show
        // those, not the question and model the turn had before.
        const current = settingsStore.llmConfig?.second_opinion;
        if (!current?.enabled) {
          chatStore.pushMessage({
            type: "error",
            error: `Replay stopped: no second-opinion model is configured to re-ask ${model}'s second opinion.`,
          });
          return;
        }
        await sendMessage(question, { secondOpinionModel: current.model });
      }
      if (replayShouldStop()) return;
    }
  } finally {
    chatStore.isReplaying = false;
  }
}

function replayShouldStop(): boolean {
  const msgs = chatStore.messages;
  for (let i = msgs.length - 1; i >= 0; i--) {
    const m = msgs[i];
    if (m.type === "error") return true;
    if (m.type === "assistant_message") {
      return m.content === "Generation stopped.";
    }
    if (m.type === "user_message") return false;
  }
  return false;
}

/**
 * Extract clarify options from assistant text.
 * Only extracts from clarifying questions (text with "?" before list items).
 */
export function extractClarifyOptions(text: string): string[] {
  if (!text.includes("?")) return [];
  const lines = text.split("\n");

  const optionRe = /^[-*]?\s*\*\*(.+?)\*\*\s*[—–-]/;
  const bulletRe = /^[-*]\s+(.+?)\s*[—–-]/;
  const plainRe = /^[-*]\s+(\w[\w\s]*?)\s*[—–]\s+\S/;
  const bareRe = /^(\w[\w\s_]*?)\s*[—–-]\s+\S/;
  const numberedRe = /^\d+[.)]\s+\*?\*?(.+?)\*?\*?\s*[—–:\-]\s+\S/;
  const backtickRe = /^[-*]?\s*`([^`]+)`\s*[—–:\-]\s+\S/;

  for (let q = 0; q < lines.length; q++) {
    if (!lines[q].includes("?")) continue;
    const options: string[] = [];
    for (let i = q + 1; i < lines.length; i++) {
      const match =
        lines[i].match(optionRe) ||
        lines[i].match(backtickRe) ||
        lines[i].match(bulletRe) ||
        lines[i].match(plainRe) ||
        lines[i].match(bareRe) ||
        lines[i].match(numberedRe);
      if (match) {
        options.push(match[1].trim());
      }
    }
    if (options.length >= 2) return options;
  }
  return [];
}
