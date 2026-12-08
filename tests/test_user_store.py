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
    ReportStore,
    StoreError,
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


def _legacy_project(root: Path, *, corrupt: bool = False) -> Path:
    ds = root / ".datasight"
    (ds / "conversations").mkdir(parents=True)
    (ds / "conversations" / "s1.json").write_text(json.dumps(CONVERSATION), encoding="utf-8")
    if corrupt:
        (ds / "conversations" / "broken.json").write_text("{not json", encoding="utf-8")
    (ds / "bookmarks.json").write_text(json.dumps(BOOKMARKS), encoding="utf-8")
    (ds / "reports.json").write_text(json.dumps(REPORTS), encoding="utf-8")
    (ds / "dashboard.json").write_text(json.dumps(DASHBOARD), encoding="utf-8")
    (ds / "query_log.jsonl").write_text("{}\n", encoding="utf-8")
    return root


def _db(root: Path) -> ProjectDB:
    return ProjectDB(root / ".datasight" / "datasight.db")


def _strip_owner(items):
    return [{k: v for k, v in item.items() if k != "owner"} for item in items]


def test_migration_round_trips_every_record(tmp_path):
    root = _legacy_project(tmp_path, corrupt=True)

    report = migrate_legacy_json(root, owner="alice", skip_bad=True)

    assert report.counts == {"conversations": 1, "bookmarks": 2, "reports": 1, "dashboards": 1}
    assert [p.name for p, _ in report.bad_files] == ["broken.json"]
    db = _db(root)
    assert ConversationStore(db, "alice").get("s1") == CONVERSATION
    assert _strip_owner(BookmarkStore(db, "alice").list_all()) == BOOKMARKS
    assert _strip_owner(ReportStore(db, "alice").list_all()) == REPORTS
    assert DashboardStore(db, "alice").get_all() == DASHBOARD
    # New IDs continue above the imported ones.
    assert BookmarkStore(db, "alice").add("SELECT 9")["id"] == 8

    ds = root / ".datasight"
    assert (ds / "conversations" / "broken.json").exists()
    assert not (ds / "conversations" / "s1.json").exists()
    assert (ds / "legacy-json" / "conversations" / "s1.json").exists()
    assert (ds / "legacy-json" / "bookmarks.json").exists()
    # Files that stay as files are not touched.
    assert (ds / "query_log.jsonl").exists()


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


def test_open_refuses_legacy_files_without_owner(tmp_path):
    root = _legacy_project(tmp_path)
    with pytest.raises(StoreError, match="datasight migrate"):
        open_project_db(root, auto_migrate_owner=None)
    open_project_db(root, auto_migrate_owner="alice").close()
    assert ConversationStore(_db(root), "alice").exists("s1")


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
    assert bob.get("s1") == CONVERSATION  # readable
    with pytest.raises(PermissionError):
        bob.save("s1")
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
