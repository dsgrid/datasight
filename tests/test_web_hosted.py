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
def _clean_state(monkeypatch):
    scrub_datasight_env()
    monkeypatch.setattr(web_app, "_auto_load_retry_at", 0.0)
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
        ("POST", "/api/settings/second-opinion-llm"),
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


def test_hosted_users_see_only_their_own_content(hosted):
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
        assert client.get("/api/conversations/s1", headers=BOB).status_code == 404
        assert client.post("/api/export/s1", headers=BOB, json={}).status_code == 404
        # Saving against another user's session is refused before anything is written.
        refused = client.post(
            "/api/dashboard", headers=BOB, json={"items": [{"type": "note"}], "session_id": "s1"}
        )
        assert refused.status_code == 404
        assert client.get("/api/dashboard", headers=BOB).json()["items"] == []
        chat = client.post("/api/chat", headers=BOB, json={"message": "hi", "session_id": "s1"})
        assert "Conversation not found" in chat.text and "alice" not in chat.text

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


def test_users_cannot_read_each_others_content(two_users):
    client = two_users
    bookmark = client.post(
        "/api/bookmarks", headers=ALICE, json={"sql": "SELECT 1", "name": "one"}
    ).json()["bookmark"]
    report = client.post("/api/reports", headers=ALICE, json={"sql": "SELECT 2"}).json()["report"]
    client.post("/api/dashboard", headers=ALICE, json={"items": [{"type": "note", "text": "a"}]})
    alice = web_app._user_states["alice"].conversations
    assert alice is not None
    alice.put(
        "s1",
        {"title": "Coal", "messages": [], "events": [{"event": "user_message", "data": {}}]},
    )

    # ?owner= is ignored: every list is the caller's own.
    for path, key in [
        ("/api/bookmarks", "bookmarks"),
        ("/api/reports", "reports"),
        ("/api/conversations", "conversations"),
    ]:
        assert client.get(f"{path}?owner=alice", headers=BOB).json()[key] == []
    assert client.get("/api/dashboard?owner=alice", headers=BOB).json()["items"] == []

    # Nothing of Alice's can be read by ID, run, or copied.
    assert client.get("/api/conversations/s1", headers=BOB).status_code == 404
    assert client.get("/api/dashboard?session_id=s1", headers=BOB).status_code == 404
    spec = client.get("/api/conversations/s1/events/0/plotly-spec", headers=BOB)
    assert spec.status_code == 404
    assert client.post(f"/api/reports/{report['id']}/run", headers=BOB).json()["ok"] is False
    assert client.get("/api/users", headers=BOB).status_code in (404, 405)
    for path in [
        "/api/conversations/s1/copy",
        f"/api/bookmarks/{bookmark['id']}/copy",
        f"/api/reports/{report['id']}/copy",
        "/api/dashboard/copy?owner=alice",
    ]:
        assert client.post(path, headers=BOB).status_code in (404, 405), path

    # Nor changed.
    client.delete(f"/api/bookmarks/{bookmark['id']}", headers=BOB)
    assert len(client.get("/api/bookmarks", headers=ALICE).json()["bookmarks"]) == 1
    patched = client.patch(f"/api/reports/{report['id']}", headers=BOB, json={"name": "x"})
    assert patched.json()["ok"] is False


def test_invalid_session_id_is_a_client_error(two_users):
    assert two_users.get("/api/conversations/bad.id", headers=BOB).status_code == 400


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


async def test_failed_auto_load_is_retried_after_a_cooldown(hosted, monkeypatch):
    from types import SimpleNamespace

    from datasight.exceptions import ProjectError

    monkeypatch.setenv("DATASIGHT_AUTO_LOAD_PROJECT", hosted)
    original = web_app.load_project
    calls = []

    async def flaky(path, state):
        calls.append(state.user)
        if len(calls) == 1:
            msg = "S3 hiccup"
            raise ProjectError(msg)
        return await original(path, state)

    def request(user):
        return SimpleNamespace(state=SimpleNamespace(user=user))

    monkeypatch.setattr(web_app, "load_project", flaky)
    dave = await web_app.get_state(request("dave"))
    assert not dave.project_loaded and web_app._user_states["dave"] is dave
    erin = await web_app.get_state(request("erin"))
    assert not erin.project_loaded and calls == ["dave"]  # in the cooldown

    monkeypatch.setattr(web_app, "_auto_load_retry_at", 0.0)  # cooldown over
    dave = await web_app.get_state(request("dave"))  # a cached unloaded state retries
    assert dave.project_loaded and calls == ["dave", "dave"]
    assert await web_app.get_state(request("dave")) is dave


def test_hosted_web_runtime_does_not_load_the_project_env(hosted, monkeypatch):
    import os

    from datasight.cli import prepare_web_runtime

    Path(hosted, ".env").write_text("DATASIGHT_LEAK_CHECK=1\n", encoding="utf-8")
    monkeypatch.delenv("DATASIGHT_LEAK_CHECK", raising=False)
    monkeypatch.setenv("PORT", os.environ.get("PORT", "8084"))
    monkeypatch.setenv("DATASIGHT_AUTO_LOAD_PROJECT", "")
    monkeypatch.setattr("datasight.cli.load_global_env", lambda override: False)
    prepare_web_runtime(port=None, model=None, project_dir=hosted)
    assert "DATASIGHT_LEAK_CHECK" not in os.environ


def test_python_export_does_not_change_the_process_environment(two_users, hosted):
    import os

    Path(hosted, ".env").write_text("DATASIGHT_LEAK_CHECK=1\n", encoding="utf-8")
    db_path, db_mode = web_app._resolve_export_db_target(web_app._user_states["alice"])
    assert db_mode == "duckdb" and db_path.endswith(".duckdb")
    assert "DATASIGHT_LEAK_CHECK" not in os.environ


@pytest.mark.parametrize(("hosted_mode", "provider"), [(False, "ollama"), (True, "anthropic")])
async def test_health_check_settings_precedence(tmp_path, monkeypatch, hosted_mode, provider):
    # Local: os.environ holds the LLM settings change, which wins over .env.
    # Hosted: what the project loaded with, not the .env as edited since.
    Path(tmp_path, ".env").write_text("LLM_PROVIDER=openai\n", encoding="utf-8")
    monkeypatch.setenv("LLM_PROVIDER", "ollama")
    if hosted_mode:
        monkeypatch.setenv("DATASIGHT_HOSTED", "1")
    state = web_app.AppState("alice")
    state.project_dir = str(tmp_path)
    state.env = {"LLM_PROVIDER": "anthropic", "ANTHROPIC_API_KEY": "sk-test"}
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


@pytest.mark.parametrize("hosted_mode", [False, True])
def test_cross_site_requests_are_refused(hosted_mode, monkeypatch, project_dir):
    if hosted_mode:
        monkeypatch.setenv("DATASIGHT_HOSTED", "1")
        monkeypatch.setenv("DATASIGHT_PROJECTS", project_dir)
    refused = [
        {"Sec-Fetch-Site": "cross-site"},
        {"Sec-Fetch-Site": "same-site"},
        # No Fetch Metadata (plain HTTP, not localhost): Origin decides.
        {"Origin": "http://evil.example"},
        {"Origin": "null"},
    ]
    allowed = [
        {"Sec-Fetch-Site": "same-origin"},
        {"Sec-Fetch-Site": "none"},
        {"Origin": "http://testserver"},  # TestClient's Host
        {},  # not a browser
    ]
    with TestClient(web_app.app) as client:
        for headers in refused:
            for method in ("POST", "GET"):  # some GETs run the LLM
                response = client.request(
                    method, "/api/settings", headers={**ALICE, **headers}, json={}
                )
                assert response.status_code == 403, (method, headers)
        for headers in allowed:
            response = client.post("/api/settings", headers={**ALICE, **headers}, json={})
            assert response.status_code == 200, headers


def test_alb_mode_refuses_unverified_email(alb, monkeypatch):
    sign, _ = alb
    with TestClient(web_app.app) as client:
        assert (
            client.get("/api/project", headers=sign({"email_verified": False})).status_code == 401
        )
        assert (
            client.get("/api/project", headers=sign({"email_verified": "false"})).status_code
            == 401
        )
        assert (
            client.get("/api/project", headers=sign({"email_verified": True})).status_code == 200
        )
        # Another claim is the identity: email_verified doesn't matter.
        monkeypatch.setenv("DATASIGHT_USER_CLAIM", "sub")
        assert (
            client.get("/api/project", headers=sign({"email_verified": False})).status_code == 200
        )


ALB_ARN = "arn:aws:elasticloadbalancing:us-west-2:123456789012:loadbalancer/app/ds/abc"


@pytest.fixture()
def alb(hosted, monkeypatch):
    """Hosted behind a load balancer; returns (function that signs tokens, key URLs fetched)."""
    import time

    import jwt
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric import ec

    import datasight.web.hosted as hosted_module

    key = ec.generate_private_key(ec.SECP256R1())
    monkeypatch.setenv("DATASIGHT_ALB_ARN", ALB_ARN)
    monkeypatch.setattr(hosted_module, "_alb_keys", {})
    fetched = []

    def fetch(url):
        fetched.append(url)
        return key.public_key().public_bytes(
            serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo
        )

    monkeypatch.setattr(hosted_module, "_fetch_alb_key", fetch)

    def sign(claims=None, *, signer=ALB_ARN, signing_key=key, exp_in=60, header_exp=True):
        # Like the load balancer's: expiry in the header, not the payload.
        payload = {"sub": "123", "email": "alice@example.com", **(claims or {})}
        headers = {"kid": "1234-abcd", "signer": signer}
        if header_exp:
            headers["exp"] = int(time.time()) + exp_in
        token = jwt.encode(payload, signing_key, algorithm="ES256", headers=headers)
        return {"x-amzn-oidc-data": token}

    return sign, fetched


def test_alb_token_names_the_user(alb):
    sign, fetched = alb
    with TestClient(web_app.app) as client:
        assert client.get("/api/project", headers=sign()).json()["user"] == "alice@example.com"
        assert client.get("/api/project", headers=sign()).status_code == 200
    assert fetched == ["https://public-keys.auth.elb.us-west-2.amazonaws.com/1234-abcd"]


def test_alb_user_claim_is_configurable(alb, monkeypatch):
    monkeypatch.setenv("DATASIGHT_USER_CLAIM", "sub")
    sign, _ = alb
    with TestClient(web_app.app) as client:
        assert client.get("/api/project", headers=sign()).json()["user"] == "123"


def test_alb_mode_refuses_bad_tokens_and_ignores_the_user_header(alb):
    import time

    from cryptography.hazmat.primitives.asymmetric import ec

    other_key = ec.generate_private_key(ec.SECP256R1())
    sign, _ = alb
    with TestClient(web_app.app) as client:
        for headers in (
            ALICE,  # the plain header is not trusted
            sign(signer=ALB_ARN.replace("abc", "other")),
            sign(signing_key=other_key),
            sign(exp_in=-60),
            sign(header_exp=False),
            sign({"exp": int(time.time()) - 60}),  # an expired payload exp still counts
            {**sign(), **ALICE, "x-amzn-oidc-data": "not-a-token"},
        ):
            assert client.get("/api/project", headers=headers).status_code == 401


def test_alb_key_url_for_govcloud():
    from datasight.web.hosted import _alb_key_url

    arn = "arn:aws-us-gov:elasticloadbalancing:us-gov-west-1:1:loadbalancer/app/ds/abc"
    assert _alb_key_url(arn, "k") == (
        "https://s3-us-gov-west-1.amazonaws.com/aws-elb-public-keys-prod-us-gov-west-1/k"
    )


def test_alb_mode_refuses_to_start_without_es256(alb, monkeypatch):
    import jwt.algorithms

    monkeypatch.setattr(jwt.algorithms, "get_default_algorithms", lambda: {"HS256": None})
    with pytest.raises(RuntimeError, match="hosted extra"):
        with TestClient(web_app.app):
            pass
