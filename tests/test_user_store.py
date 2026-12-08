"""SQLite user store and migration from .datasight/ JSON files."""

import json
from pathlib import Path

import pytest
from click.testing import CliRunner

from datasight.cli import cli
from datasight.user_store import (
    BookmarkStore,
    ConversationStore,
    DashboardStore,
    ProjectDB,
    QueryLogStore,
    ReportStore,
    StoreError,
    TemplateStore,
    migrate_legacy_json,
    open_project_db,
)

CONVERSATION = {
    "title": "Coal generation",
    "messages": [{"role": "user", "content": "How much coal?"}],
    "events": [{"event": "user_message", "data": {"text": "How much coal?"}}],
}
BOOKMARKS = [
    {"id": 3, "sql": "SELECT 1", "tool": "run_sql", "name": "one"},
    {"id": 7, "sql": "SELECT 2", "tool": "run_sql", "name": "two"},
]
REPORTS = [{"id": 5, "sql": "SELECT 3", "tool": "visualize_data", "name": "r", "plotly_spec": {}}]
DASHBOARD = {
    "items": [{"id": 2, "type": "note", "text": "hi"}],
    "columns": 2,
    "filters": [],
    "title": "D",
}
TEMPLATE = {"name": "fuel", "description": "Fuel mix", "items": [], "required_tables": ["plants"]}
LOG_ENTRIES = [
    {"timestamp": "2026-01-01T00:00:00+00:00", "session_id": "s1", "sql": "SELECT 1"},
    {"timestamp": "2026-01-01T00:00:01+00:00", "session_id": "s1", "type": "cost"},
]


def _legacy_project(root: Path, *, corrupt: bool = False) -> Path:
    ds = root / ".datasight"
    (ds / "conversations").mkdir(parents=True)
    (ds / "conversations" / "s1.json").write_text(json.dumps(CONVERSATION), encoding="utf-8")
    if corrupt:
        (ds / "conversations" / "broken.json").write_text("{not json", encoding="utf-8")
    (ds / "bookmarks.json").write_text(json.dumps(BOOKMARKS), encoding="utf-8")
    (ds / "reports.json").write_text(json.dumps(REPORTS), encoding="utf-8")
    (ds / "dashboard.json").write_text(json.dumps(DASHBOARD), encoding="utf-8")
    (ds / "templates").mkdir()
    (ds / "templates" / "fuel.json").write_text(json.dumps(TEMPLATE), encoding="utf-8")
    lines = [json.dumps(e) for e in LOG_ENTRIES]
    (ds / "query_log.jsonl").write_text(f"{lines[0]}\nnot json\n{lines[1]}\n", encoding="utf-8")
    (ds / "grounding_snapshot.json").write_text("{}", encoding="utf-8")
    return root


def _db(root: Path) -> ProjectDB:
    return ProjectDB(root / ".datasight" / "datasight.db")


def _strip_owner(items):
    return [{k: v for k, v in item.items() if k != "owner"} for item in items]


def test_migration_round_trips_every_record(tmp_path):
    root = _legacy_project(tmp_path, corrupt=True)

    report = migrate_legacy_json(root, owner="alice", skip_bad=True)

    assert report.counts == {
        "conversations": 1,
        "bookmarks": 2,
        "reports": 1,
        "dashboards": 1,
        "templates": 1,
        "query log entries": 2,
    }
    assert [p.name for p, _ in report.bad_files] == ["broken.json"]
    db = _db(root)
    assert ConversationStore(db, "alice").get("s1") == CONVERSATION
    assert _strip_owner(BookmarkStore(db, "alice").list_all()) == BOOKMARKS
    assert _strip_owner(ReportStore(db, "alice").list_all()) == REPORTS
    assert DashboardStore(db, "alice").get_all() == DASHBOARD
    assert TemplateStore(db, "alice").get("fuel") == TEMPLATE
    assert QueryLogStore(db, None).recent() == LOG_ENTRIES
    # New IDs continue above the imported ones.
    assert BookmarkStore(db, "alice").add("SELECT 9")["id"] == 8

    ds = root / ".datasight"
    assert (ds / "conversations" / "broken.json").exists()
    assert not (ds / "conversations" / "s1.json").exists()
    assert (ds / "legacy-json" / "conversations" / "s1.json").exists()
    assert (ds / "legacy-json" / "bookmarks.json").exists()
    assert (ds / "legacy-json" / "templates" / "fuel.json").exists()
    assert (ds / "legacy-json" / "query_log.jsonl").exists()
    # Files that stay as files are not touched.
    assert (ds / "grounding_snapshot.json").exists()


def test_migration_refuses_bad_files_without_skip_bad(tmp_path):
    root = _legacy_project(tmp_path, corrupt=True)
    with pytest.raises(StoreError, match="broken.json"):
        migrate_legacy_json(root, owner="alice")
    assert not (root / ".datasight" / "datasight.db").exists()
    assert (root / ".datasight" / "bookmarks.json").exists()


def test_migration_second_run_does_nothing(tmp_path):
    root = _legacy_project(tmp_path)
    migrate_legacy_json(root, owner="alice")
    (root / ".datasight" / "bookmarks.json").write_text("[]", encoding="utf-8")
    assert migrate_legacy_json(root, owner="bob").already_migrated
    assert _db(root).owners() == ["alice"]


def test_dry_run_writes_nothing(tmp_path):
    root = _legacy_project(tmp_path)
    assert migrate_legacy_json(root, owner="alice", dry_run=True).counts["bookmarks"] == 2
    assert not (root / ".datasight" / "datasight.db").exists()


def test_open_requires_migrate_command(tmp_path):
    root = _legacy_project(tmp_path)
    for read_only in (False, True):
        with pytest.raises(StoreError, match="datasight migrate"):
            open_project_db(root, read_only=read_only)
    assert not (root / ".datasight" / "datasight.db").exists()
    migrate_legacy_json(root, owner="alice")
    open_project_db(root).close()
    assert ConversationStore(_db(root), "alice").exists("s1")


def test_migrated_db_takes_directory_permissions(tmp_path):
    root = _legacy_project(tmp_path)
    (root / ".datasight").chmod(0o775)
    migrate_legacy_json(root, owner="alice")
    assert (root / ".datasight" / "datasight.db").stat().st_mode & 0o777 == 0o664


def test_new_db_takes_directory_permissions(tmp_path):
    (tmp_path / ".datasight").mkdir(mode=0o775)
    (tmp_path / ".datasight").chmod(0o775)
    _db(tmp_path).close()
    assert (tmp_path / ".datasight" / "datasight.db").stat().st_mode & 0o777 == 0o664


def test_current_db_opens_without_write_access(tmp_path):
    _db(tmp_path).close()
    path = tmp_path / ".datasight" / "datasight.db"
    path.chmod(0o444)
    try:
        db = _db(tmp_path)  # another user who can only read it
        assert ConversationStore(db, "bob").list_all() == []
        db.close()
    finally:
        path.chmod(0o644)


def test_migrate_command(tmp_path):
    root = _legacy_project(tmp_path)
    result = CliRunner().invoke(cli, ["migrate", "--project-dir", str(root), "--owner", "jdoe"])
    assert result.exit_code == 0, result.output
    assert "1 conversations" in result.output
    assert _db(root).owners() == ["jdoe"]


def test_conversations_are_owned(tmp_path):
    db = _db(tmp_path)
    alice = ConversationStore(db, "alice")
    alice.get("s1").update(CONVERSATION)
    alice.save("s1")

    bob = ConversationStore(db, "bob")
    assert bob.list_all() == []
    with pytest.raises(PermissionError, match="not found"):
        bob.get("s1")
    with pytest.raises(PermissionError):
        bob.put("s1", {"title": "Mine now", "messages": [], "events": []})
    assert ConversationStore(db, None).get("s1") == CONVERSATION  # admin view
    bob.delete("s1")
    bob.clear_all()
    assert alice.exists("s1")
    assert ConversationStore(db, None).list_all() == [
        {"session_id": "s1", "owner": "alice", "title": "Coal generation", "message_count": 1}
    ]


def test_dashboards_are_per_owner(tmp_path):
    db = _db(tmp_path)
    DashboardStore(db, "alice").save_all([{"type": "note"}], columns=2, title="A")
    assert DashboardStore(db, "alice").get_all()["items"] == [{"type": "note", "id": 1}]
    assert DashboardStore(db, "bob").get_all()["items"] == []


def test_first_saves_of_a_session_cannot_both_win(tmp_path, monkeypatch):
    db = _db(tmp_path)
    alice, bob = ConversationStore(db, "alice"), ConversationStore(db, "bob")
    alice.get("s2").update(CONVERSATION)
    bob.get("s2").update({**CONVERSATION, "title": "Bob's"})  # both saw no owner
    alice.save("s2")
    # Bob checked ownership before Alice's first save landed.
    monkeypatch.setattr(bob, "owner_of", lambda session_id: None)
    with pytest.raises(PermissionError):
        bob.save("s2")
    assert ConversationStore(db, None).list_all()[0]["title"] == "Coal generation"


def test_dashboard_only_sessions_are_listed_on_request(tmp_path):
    alice = ConversationStore(_db(tmp_path), "alice")
    alice.get("d1").update({"events": [], "dashboard": {"items": [{"id": 1}]}})
    alice.save("d1")
    assert alice.list_all() == []
    assert [s["session_id"] for s in alice.list_all(with_dashboards=True)] == ["d1"]


def test_migration_reports_lists_with_non_object_entries(tmp_path):
    root = _legacy_project(tmp_path)
    (root / ".datasight" / "bookmarks.json").write_text("[null]", encoding="utf-8")
    dry = migrate_legacy_json(root, owner="alice", dry_run=True, skip_bad=True)
    assert [p.name for p, _ in dry.bad_files] == ["bookmarks.json"]
    migrate_legacy_json(root, owner="alice", skip_bad=True)
    assert ReportStore(_db(root), "alice").list_all()
    assert (root / ".datasight" / "bookmarks.json").exists()  # left in place


def test_migration_never_replaces_a_published_database(tmp_path):
    from datasight.user_store import _write_new_db

    root = _legacy_project(tmp_path)
    ds = root / ".datasight"
    db = _db(root)
    store = ConversationStore(db, "bob")
    store.get("new").update(CONVERSATION)
    store.save("new")  # another migration (or the app) published first
    db.close()
    assert not _write_new_db(ds, "alice", [], BOOKMARKS, [], None, [], [])
    assert _db(root).owners() == ["bob"]
    assert sorted(p.name for p in ds.iterdir() if ".tmp" in p.name) == []


def test_saved_conversations_turn_missing_and_infinite_values_into_null(tmp_path):
    import pandas as pd

    alice = ConversationStore(_db(tmp_path), "alice")
    alice.get("s3").update(
        {**CONVERSATION, "plot": {"y": [pd.NA, (1.0, float("inf"))], "x": float("nan")}}
    )
    alice.save("s3")
    saved = json.loads(_db(tmp_path).query("SELECT data FROM conversations")[0]["data"])
    assert saved["plot"] == {"y": [None, [1.0, None]], "x": None}


def test_migrating_a_project_without_datasight_dir(tmp_path):
    report = migrate_legacy_json(tmp_path, owner="alice")
    assert report.counts["conversations"] == 0
    assert (tmp_path / ".datasight" / "datasight.db").exists()


@pytest.mark.parametrize(
    ("bookmarks", "reason"),
    [
        ([{"id": "invalid", "sql": "SELECT 1"}], "expected integer IDs"),
        ([{"id": True, "sql": "SELECT 1"}], "expected integer IDs"),
        ([{"id": 1, "sql": "SELECT 1"}, {"id": 1, "sql": "SELECT 2"}], "duplicate IDs"),
    ],
)
def test_migration_skips_lists_with_unusable_ids(tmp_path, bookmarks, reason):
    root = _legacy_project(tmp_path)
    (root / ".datasight" / "bookmarks.json").write_text(json.dumps(bookmarks), encoding="utf-8")
    dry = migrate_legacy_json(root, owner="alice", dry_run=True, skip_bad=True)
    assert [(p.name, why) for p, why in dry.bad_files] == [("bookmarks.json", reason)]
    migrate_legacy_json(root, owner="alice", skip_bad=True)
    assert ReportStore(_db(root), "alice").list_all()
    assert (root / ".datasight" / "bookmarks.json").exists()


def test_read_only_open_creates_nothing(tmp_path):
    db = open_project_db(tmp_path, read_only=True)
    assert ConversationStore(db, None).list_all() == []
    assert not (tmp_path / ".datasight").exists()


def test_read_only_open_works_in_unwritable_directory(tmp_path):
    db = open_project_db(tmp_path)
    ReportStore(db, "me").add("SELECT 3", "visualize_data", "r")
    db.close()
    ds = tmp_path / ".datasight"
    ds.chmod(0o555)
    try:
        ro = open_project_db(tmp_path, read_only=True)
        assert len(ReportStore(ro, None).list_all()) == 1
        ro.close()
        result = CliRunner().invoke(cli, ["report", "list", "--project-dir", str(tmp_path)])
        assert result.exit_code == 0, result.output
    finally:
        ds.chmod(0o755)


def test_query_log_recent_is_per_owner_and_oldest_first(tmp_path):
    db = _db(tmp_path)
    for i in range(3):
        QueryLogStore(db, "alice").add({"session_id": "s", "sql": f"SELECT {i}"})
    QueryLogStore(db, "bob").add({"session_id": "t", "sql": "SELECT 9", "type": "cost"})
    assert [e["sql"] for e in QueryLogStore(db, "alice").recent(2)] == ["SELECT 1", "SELECT 2"]
    assert len(QueryLogStore(db, None).recent()) == 4
    assert db.query("SELECT type FROM query_log WHERE owner = 'bob'")[0]["type"] == "cost"


def test_replace_takes_over_another_owners_session(tmp_path):
    db = _db(tmp_path)
    ConversationStore(db, "alice").put("s1", {"title": "Old", "events": [], "messages": []})
    ConversationStore(db, "bob").replace("s1", {"title": "New", "events": [], "messages": []})
    assert ConversationStore(db, None).owner_of("s1") == "bob"
    assert ConversationStore(_db(tmp_path), "bob").get("s1")["title"] == "New"
