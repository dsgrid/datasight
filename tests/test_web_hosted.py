"""Hosted (multi-user) mode: user header, refused routes, project catalog."""

from pathlib import Path

import pytest
from fastapi.testclient import TestClient

import datasight.web.app as web_app
from datasight.user_store import ConversationStore
from datasight.web.hosted import valid_user

from tests._env_helpers import scrub_datasight_env

ALICE = {"X-Datasight-User": "alice"}
BOB = {"X-Datasight-User": "bob"}


def _drop_hosted_states():
    for state in web_app._user_states.values():
        state.clear_project()
    for shared in web_app._shared_projects.values():
        shared["sql_runner"].close()
        shared["db"].close()
    web_app._user_states.clear()
    web_app._shared_projects.clear()


@pytest.fixture(autouse=True)
def _clean_state():
    scrub_datasight_env()
    web_app._state.clear_project()
    _drop_hosted_states()
    yield
    web_app._state.clear_project()
    _drop_hosted_states()


@pytest.fixture()
def hosted(monkeypatch, project_dir):
    monkeypatch.setenv("DATASIGHT_HOSTED", "1")
    monkeypatch.setenv("DATASIGHT_PROJECTS", project_dir)
    return project_dir


def test_local_mode_needs_no_header():
    with TestClient(web_app.app) as client:
        body = client.get("/api/project").json()
    assert body["hosted"] is False
    assert body["user"]


def test_hosted_requires_valid_user(hosted):
    with TestClient(web_app.app) as client:
        assert client.get("/api/project").status_code == 401
        assert client.get("/api/project", headers={"X-Datasight-User": "../x"}).status_code == 401
        body = client.get("/api/project", headers=ALICE).json()
    assert body["hosted"] is True
    assert body["user"] == "alice"


def test_hosted_user_header_is_configurable(hosted, monkeypatch):
    monkeypatch.setenv("DATASIGHT_USER_HEADER", "X-Remote-User")
    with TestClient(web_app.app) as client:
        assert client.get("/api/project", headers=ALICE).status_code == 401
        assert client.get("/api/project", headers={"X-Remote-User": "bob"}).json()["user"] == "bob"


def test_hosted_static_page_needs_no_header(hosted):
    with TestClient(web_app.app) as client:
        assert client.get("/").status_code != 401


@pytest.mark.parametrize(
    ("method", "path"),
    [
        ("GET", "/api/explore/browse"),
        ("POST", "/api/explore"),
        ("POST", "/api/add-files"),
        ("POST", "/api/projects/validate"),
        ("DELETE", "/api/projects/recent/tmp/x"),
        ("POST", "/api/settings/llm"),
        ("POST", "/api/tidy/apply"),
        ("GET", "/api/tidy/detect"),
        ("POST", "/api/measures/editor/upsert"),
    ],
)
def test_hosted_refuses_local_only_routes(hosted, method, path):
    with TestClient(web_app.app) as client:
        response = client.request(method, path, headers=ALICE, json={})
    assert response.status_code == 403


def test_hosted_lists_catalog_and_loads_only_catalog_projects(hosted, tmp_path_factory):
    other = tmp_path_factory.mktemp("other")
    with TestClient(web_app.app) as client:
        projects = client.get("/api/projects/recent", headers=ALICE).json()["projects"]
        assert [p["path"] for p in projects] == [hosted]

        refused = client.post("/api/projects/load", headers=ALICE, json={"path": str(other)})
        assert refused.json() == {"success": False, "error": "Project is not in the catalog"}

        loaded = client.post("/api/projects/load", headers=ALICE, json={"path": hosted})
        assert loaded.json()["success"] is True


def test_hosted_users_own_their_content_and_only_read_others(hosted):
    with TestClient(web_app.app) as client:
        assert client.post("/api/projects/load", headers=ALICE, json={"path": hosted}).json()[
            "success"
        ]
        client.post("/api/bookmarks", headers=ALICE, json={"sql": "SELECT 1", "name": "mine"})
        client.post("/api/dashboard", headers=ALICE, json={"items": [{"type": "note"}]})
        db = web_app._user_states["alice"].db
        assert client.post("/api/projects/load", headers=BOB, json={"path": hosted}).json()[
            "success"
        ]
        assert db is not None
        ConversationStore(db, "alice").put(
            "s1", {"title": "Coal", "messages": [], "events": [{"event": "user_message"}]}
        )

        assert len(client.get("/api/bookmarks", headers=ALICE).json()["bookmarks"]) == 1
        assert len(client.get("/api/conversations", headers=ALICE).json()["conversations"]) == 1
        assert client.get("/api/conversations/s1", headers=ALICE).json()["title"] == "Coal"

        assert client.get("/api/bookmarks", headers=BOB).json()["bookmarks"] == []
        assert client.get("/api/dashboard", headers=BOB).json()["items"] == []
        assert client.get("/api/conversations", headers=BOB).json()["conversations"] == []
        # Bob can read Alice's conversation, but only read it.
        assert client.get("/api/conversations/s1", headers=BOB).json()["read_only"] is True
        assert client.post("/api/export/s1", headers=BOB, json={}).status_code == 404
        # Saving against another user's session is refused before anything is written.
        refused = client.post(
            "/api/dashboard", headers=BOB, json={"items": [{"type": "note"}], "session_id": "s1"}
        )
        assert refused.status_code == 404
        assert client.get("/api/dashboard", headers=BOB).json()["items"] == []
        chat = client.post("/api/chat", headers=BOB, json={"message": "hi", "session_id": "s1"})
        assert "belongs to alice" in chat.text

    assert ConversationStore(db, None).list_all()[0]["owner"] == "alice"
    assert ConversationStore(db, "alice").get("s1")["events"] == [{"event": "user_message"}]


def test_hosted_catalog_check_expands_home(hosted, monkeypatch):
    project = Path(hosted)
    monkeypatch.setenv("HOME", str(project.parent))
    with TestClient(web_app.app) as client:
        loaded = client.post(
            "/api/projects/load", headers=ALICE, json={"path": f"~/{project.name}"}
        )
    assert loaded.json()["success"] is True
    assert loaded.json()["path"] == str(project.resolve())


def test_hosted_startup_does_not_auto_load_uncataloged_project(
    hosted, monkeypatch, tmp_path_factory
):
    import shutil

    other = tmp_path_factory.mktemp("other") / "project"
    shutil.copytree(hosted, other)  # a valid project, just not in the catalog
    monkeypatch.setenv("DATASIGHT_AUTO_LOAD_PROJECT", str(other))
    with TestClient(web_app.app) as client:
        assert client.get("/api/project", headers=ALICE).json()["loaded"] is False


@pytest.mark.parametrize(
    ("name", "ok"),
    [
        ("alice", True),
        ("alice.smith@example.org", True),
        ("a_b-c+d", True),
        ("", False),
        ("../etc", False),
        ("a/b", False),
        (".hidden", False),
        ("a" * 129, False),
    ],
)
def test_valid_user(name, ok):
    assert valid_user(name) is ok


BOB = {"X-Datasight-User": "bob"}


@pytest.fixture()
def two_users(hosted):
    with TestClient(web_app.app) as client:
        for headers in (ALICE, BOB):
            assert client.post(
                "/api/projects/load", headers=headers, json={"path": hosted}
            ).json()["success"]
        yield client


def test_users_get_separate_states_sharing_project_resources(hosted):
    with TestClient(web_app.app) as client:
        client.post("/api/projects/load", headers=ALICE, json={"path": hosted})
        assert client.get("/api/project", headers=BOB).json()["loaded"] is False
        client.post("/api/projects/load", headers=BOB, json={"path": hosted})
        client.post("/api/settings", headers=ALICE, json={"explain_sql": True})
        assert client.get("/api/settings", headers=BOB).json()["explain_sql"] is False
    alice, bob = web_app._user_states["alice"], web_app._user_states["bob"]
    assert alice.sql_runner is bob.sql_runner
    assert alice.db is bob.db
    assert alice.conversations is not bob.conversations


def test_users_read_and_copy_each_others_content(two_users):
    client = two_users
    bookmark = client.post(
        "/api/bookmarks", headers=ALICE, json={"sql": "SELECT 1", "name": "one"}
    ).json()["bookmark"]
    report = client.post("/api/reports", headers=ALICE, json={"sql": "SELECT 2"}).json()["report"]

    assert client.get("/api/bookmarks", headers=BOB).json()["bookmarks"] == []
    theirs = client.get("/api/bookmarks?owner=alice", headers=BOB).json()["bookmarks"]
    assert [b["sql"] for b in theirs] == ["SELECT 1"]
    assert client.get("/api/users", headers=BOB).json() == {"users": ["alice", "bob"], "me": "bob"}

    # Bob cannot change Alice's content.
    client.delete(f"/api/bookmarks/{bookmark['id']}", headers=BOB)
    assert len(client.get("/api/bookmarks", headers=ALICE).json()["bookmarks"]) == 1
    patched = client.patch(f"/api/reports/{report['id']}", headers=BOB, json={"name": "x"})
    assert patched.json()["ok"] is False

    # Bob can run Alice's report and copy her content into his own.
    assert client.post(f"/api/reports/{report['id']}/run", headers=BOB).json()["ok"] is True
    client.post(f"/api/bookmarks/{bookmark['id']}/copy", headers=BOB)
    client.post(f"/api/reports/{report['id']}/copy", headers=BOB)
    mine = client.get("/api/bookmarks", headers=BOB).json()["bookmarks"]
    assert [(b["sql"], b["owner"]) for b in mine] == [("SELECT 1", "bob")]
    assert len(client.get("/api/reports", headers=BOB).json()["reports"]) == 1


def test_conversations_are_read_only_to_other_users(two_users):
    client = two_users
    alice = web_app._user_states["alice"].conversations
    assert alice is not None
    alice.put(
        "s1",
        {"title": "Coal", "messages": [], "events": [{"event": "user_message", "data": {}}]},
    )

    listed = client.get("/api/conversations?owner=alice", headers=BOB).json()["conversations"]
    assert [c["session_id"] for c in listed] == ["s1"]
    viewed = client.get("/api/conversations/s1", headers=BOB).json()
    assert viewed["owner"] == "alice"
    assert viewed["read_only"] is True
    assert client.get("/api/conversations/s1", headers=ALICE).json()["read_only"] is False

    reply = client.post("/api/chat", headers=BOB, json={"message": "more?", "session_id": "s1"})
    assert "belongs to alice" in reply.text

    copied = client.post("/api/conversations/s1/copy", headers=BOB).json()["session_id"]
    assert client.get(f"/api/conversations/{copied}", headers=BOB).json()["read_only"] is False


def test_dashboard_copy_appends_cards(two_users):
    client = two_users
    client.post("/api/dashboard", headers=ALICE, json={"items": [{"type": "note", "text": "a"}]})
    client.post("/api/dashboard", headers=BOB, json={"items": [{"type": "note", "text": "b"}]})
    assert client.get("/api/dashboard?owner=alice", headers=BOB).json()["items"][0]["text"] == "a"
    result = client.post("/api/dashboard/copy?owner=alice", headers=BOB).json()
    assert [i["text"] for i in result["items"]] == ["b", "a"]
    assert [i["id"] for i in result["items"]] == [1, 2]


def test_other_users_conversations_are_read_fresh(two_users):
    alice = web_app._user_states["alice"].conversations
    assert alice is not None
    alice.put("s1", {"title": "Coal", "messages": [], "events": [{"event": "user_message"}]})

    def bob_sees() -> int:
        return len(two_users.get("/api/conversations/s1", headers=BOB).json()["events"])

    assert bob_sees() == 1
    alice.get("s1")["events"].append({"event": "user_message"})
    alice.save("s1")
    assert bob_sees() == 2


async def test_new_user_state_is_published_only_after_auto_load(hosted, monkeypatch):
    import asyncio
    from types import SimpleNamespace

    monkeypatch.setenv("DATASIGHT_AUTO_LOAD_PROJECT", hosted)
    loading = asyncio.Event()
    original = web_app.load_project

    async def slow_load(path, state):
        loading.set()
        await asyncio.sleep(0.05)
        return await original(path, state)

    monkeypatch.setattr(web_app, "load_project", slow_load)
    request = SimpleNamespace(state=SimpleNamespace(user="carol"))
    first = asyncio.create_task(web_app.get_state(request))  # ty: ignore[invalid-argument-type]
    await loading.wait()
    second = await web_app.get_state(request)  # ty: ignore[invalid-argument-type]
    assert second.project_loaded
    assert await first is second


def test_python_export_does_not_change_the_process_environment(two_users, hosted):
    import os

    Path(hosted, ".env").write_text("DATASIGHT_LEAK_CHECK=1\n", encoding="utf-8")
    db_path, db_mode = web_app._resolve_export_db_target(web_app._user_states["alice"])
    assert db_mode == "duckdb" and db_path.endswith(".duckdb")
    assert "DATASIGHT_LEAK_CHECK" not in os.environ


@pytest.mark.parametrize(("hosted_mode", "provider"), [(False, "ollama"), (True, "anthropic")])
async def test_health_check_settings_precedence(tmp_path, monkeypatch, hosted_mode, provider):
    # Local: os.environ holds the LLM settings change, which wins over .env.
    # Hosted: the project's .env wins, as it does when the project loads.
    Path(tmp_path, ".env").write_text(
        "LLM_PROVIDER=anthropic\nANTHROPIC_API_KEY=sk-test\n", encoding="utf-8"
    )
    monkeypatch.setenv("LLM_PROVIDER", "ollama")
    if hosted_mode:
        monkeypatch.setenv("DATASIGHT_HOSTED", "1")
    state = web_app.AppState("alice")
    state.project_dir = str(tmp_path)
    health = await web_app._build_project_health(state)
    llm = next(c for c in health["checks"] if c["name"] == "LLM settings")
    assert llm["detail"] == provider


def test_another_user_loading_keeps_the_shared_insight_cache(hosted):
    with TestClient(web_app.app) as client:
        client.post("/api/projects/load", headers=ALICE, json={"path": hosted})
        alice = web_app._user_states["alice"]
        alice.put_insight_cache("overview", {"tables": 2})
        client.post("/api/projects/load", headers=BOB, json={"path": hosted})
        bob = web_app._user_states["bob"]
    assert bob.system_prompt == alice.system_prompt != ""
    assert bob.get_insight_cache("overview") == {"tables": 2}


async def test_concurrent_dashboard_copies_keep_every_card(two_users, monkeypatch):
    import asyncio
    import time
    from types import SimpleNamespace

    client = two_users
    client.post("/api/dashboard", headers=ALICE, json={"items": [{"type": "note", "text": "a"}]})
    bob = web_app._user_states["bob"]
    store = bob.dashboard
    assert store is not None
    original = store.get_all

    def slow_get_all():
        result = original()
        time.sleep(0.05)  # both copies read before either saves, without the lock
        return result

    monkeypatch.setattr(store, "get_all", slow_get_all)
    request = SimpleNamespace(query_params={"owner": "alice"})
    await asyncio.gather(
        web_app.copy_dashboard(request, bob),  # ty: ignore[invalid-argument-type]
        web_app.copy_dashboard(request, bob),  # ty: ignore[invalid-argument-type]
    )
    assert [i["text"] for i in original()["items"]] == ["a", "a"]
