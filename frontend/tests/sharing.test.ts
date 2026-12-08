import { describe, it, expect, beforeEach, vi } from "vitest";
import { viewOwnerContent } from "$lib/api/saved";
import { copyDashboard } from "$lib/api/dashboard";
import { sidebarStore } from "$lib/stores/sidebar.svelte";

function json(body: unknown): Response {
  return new Response(JSON.stringify(body), {
    status: 200,
    headers: { "content-type": "application/json" },
  });
}

beforeEach(() => {
  vi.restoreAllMocks();
  sidebarStore.clear();
});

describe("viewOwnerContent", () => {
  it("lists another user's saved content with ?owner= and one's own without it", async () => {
    const fetchSpy = vi
      .spyOn(globalThis, "fetch")
      .mockImplementation(async () =>
        json({ bookmarks: [], reports: [], conversations: [] }),
      );

    await viewOwnerContent("alice smith");
    const urls = fetchSpy.mock.calls.map((call) => String(call[0])).sort();
    expect(urls).toEqual([
      "/api/bookmarks?owner=alice%20smith",
      "/api/conversations?owner=alice%20smith",
      "/api/reports?owner=alice%20smith",
    ]);
    expect(sidebarStore.viewOwner).toBe("alice smith");

    fetchSpy.mockClear();
    await viewOwnerContent("");
    const own = fetchSpy.mock.calls.map((call) => String(call[0])).sort();
    expect(own).toEqual(["/api/bookmarks", "/api/conversations", "/api/reports"]);
  });
});

describe("switching owners", () => {
  it("drops a late response for an owner no longer selected", async () => {
    const pending: Array<() => void> = [];
    vi.spyOn(globalThis, "fetch").mockImplementation(async (input) => {
      const url = String(input);
      if (url.includes("owner=alice")) {
        // Alice's lists answer only after the user has switched back.
        await new Promise<void>((resolve) => pending.push(resolve));
        return json({
          bookmarks: [{ id: "1", owner: "alice" }],
          reports: [{ id: "2", owner: "alice" }],
          conversations: [{ session_id: "s", owner: "alice" }],
        });
      }
      return json({ bookmarks: [], reports: [], conversations: [] });
    });

    const aliceLoad = viewOwnerContent("alice");
    await viewOwnerContent("");
    pending.forEach((resolve) => resolve());
    await aliceLoad;

    expect(sidebarStore.viewOwner).toBe("");
    expect(sidebarStore.bookmarksCache).toEqual([]);
    expect(sidebarStore.reportsCache).toEqual([]);
    expect(sidebarStore.conversationsCache).toEqual([]);
  });
});

describe("copyDashboard", () => {
  it("saves the copied cards through the session-aware dashboard save", async () => {
    const fetchSpy = vi
      .spyOn(globalThis, "fetch")
      .mockImplementation(async () => json({ items: [], columns: 2, filters: [] }));
    await copyDashboard("alice");
    const calls = fetchSpy.mock.calls.map((call) => [String(call[0]), call[1]?.method]);
    expect(calls).toEqual([
      ["/api/dashboard/copy?owner=alice", "POST"],
      ["/api/dashboard", "POST"],
    ]);
  });
});
