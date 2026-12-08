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


@pytest.fixture(autouse=True)
def _clean_state():
    scrub_datasight_env()
    web_app._state.clear_project()
    yield
    web_app._state.clear_project()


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


def test_hosted_users_cannot_see_each_others_content(hosted):
    with TestClient(web_app.app) as client:
        assert client.post("/api/projects/load", headers=ALICE, json={"path": hosted}).json()[
            "success"
        ]
        client.post("/api/bookmarks", headers=ALICE, json={"sql": "SELECT 1", "name": "mine"})
        client.post("/api/dashboard", headers=ALICE, json={"items": [{"type": "note"}]})
        db = web_app._state.db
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
        assert client.get("/api/conversations/s1", headers=BOB).status_code == 404
        assert client.post("/api/export/s1", headers=BOB, json={}).status_code == 404
        # Saving against another user's session is refused before anything is written.
        refused = client.post(
            "/api/dashboard", headers=BOB, json={"items": [{"type": "note"}], "session_id": "s1"}
        )
        assert refused.status_code == 404
        assert client.get("/api/dashboard", headers=BOB).json()["items"] == []
        chat = client.post("/api/chat", headers=BOB, json={"message": "hi", "session_id": "s1"})
        assert "not found" in chat.text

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
