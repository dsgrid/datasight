"""Seed a project's ``.datasight/datasight.db`` through the same stores the app uses."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from datasight.user_store import (
    ConversationStore,
    DashboardStore,
    QueryLogStore,
    ReportStore,
    open_project_db,
)
from datasight.web.hosted import local_user


def seed_conversation(project_dir: str | Path, session_id: str, data: dict[str, Any]) -> None:
    db = open_project_db(project_dir)
    try:
        ConversationStore(db, local_user()).put(session_id, data)
    finally:
        db.close()


def seed_reports(project_dir: str | Path, reports: list[dict[str, Any]]) -> None:
    """Add reports in order, so they get IDs 1, 2, ... in a new project."""
    db = open_project_db(project_dir)
    try:
        store = ReportStore(db, local_user())
        for r in reports:
            store.add(r["sql"], r.get("tool", "run_sql"), r.get("name", ""), r.get("plotly_spec"))
    finally:
        db.close()


def seed_query_log(project_dir: str | Path, entries: list[dict[str, Any]]) -> None:
    db = open_project_db(project_dir)
    try:
        store = QueryLogStore(db, local_user())
        for entry in entries:
            store.add(entry)
    finally:
        db.close()


def seed_dashboard(project_dir: str | Path, dashboard: dict[str, Any]) -> None:
    db = open_project_db(project_dir)
    try:
        DashboardStore(db, local_user()).save_all(
            [dict(item) for item in dashboard.get("items", [])],
            dashboard.get("columns"),
            dashboard.get("filters"),
            dashboard.get("title"),
        )
    finally:
        db.close()
