import { describe, it, expect, beforeEach, vi } from "vitest";
import { viewOwnerContent } from "$lib/api/saved";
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
