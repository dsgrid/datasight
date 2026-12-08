"""Session archive CLI commands."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import click
from rich.console import Console
from rich.table import Table

from datasight.cli_helpers import format_epilog
from datasight.session_archive import (
    import_session_archive,
    validate_session_archive_id,
    write_session_archive,
)

_PROJECT_DIR_OPT = click.option(
    "--project-dir",
    "project_dir",
    type=click.Path(exists=True, file_okay=False),
    default=".",
    help="Project directory containing .datasight/ state (default: cwd).",
)


def _conversations(project_dir: str):
    from datasight.cli_helpers import open_cli_project_db
    from datasight.user_store import ConversationStore

    return ConversationStore(
        open_cli_project_db(str(Path(project_dir).resolve()), read_only=True), None
    )


def _load_session(project_dir: str, session_id: str) -> dict[str, Any]:
    validate_session_archive_id(session_id)
    conversations = _conversations(project_dir)
    if not conversations.exists(session_id):
        msg = (
            f"Session not found: {session_id}. "
            "Use 'datasight session list' to see available sessions."
        )
        raise click.ClickException(msg)
    return conversations.get(session_id)


@click.group(
    epilog=format_epilog(
        """
        Examples:

            datasight session list
            datasight session export abc123 --output-path analysis.zip
            datasight session import analysis.zip
            datasight session import analysis.zip --session-id copied-session --overwrite
        """
    )
)
def session() -> None:
    """Export and import shareable datasight session archives.

    Archives carry the conversation transcript and per-session dashboard
    only — never .env or LLM credentials, and never the underlying
    database. Recipients need to bring their own data.
    """


@click.command(name="list")
@_PROJECT_DIR_OPT
def session_list(project_dir: str) -> None:
    """List saved sessions available for export."""
    sessions = _conversations(project_dir).list_all(with_dashboards=True)
    if not sessions:
        click.echo("No conversations found.")
        return

    console = Console()
    table = Table(title="Available Sessions")
    table.add_column("Session ID", style="cyan", no_wrap=True)
    table.add_column("Title", overflow="fold")
    table.add_column("Owner", no_wrap=True)
    table.add_column("Messages", justify="right")
    for item in sessions:
        table.add_row(item["session_id"], item["title"], item["owner"], str(item["message_count"]))
    console.print(table)


@click.command(name="export")
@click.argument("session_id")
@_PROJECT_DIR_OPT
@click.option(
    "--output-path",
    "output_path",
    type=click.Path(dir_okay=False, path_type=Path),
    default=None,
    help="Output archive path. Defaults to <session_id>.zip in the current directory.",
)
def session_export(
    session_id: str,
    project_dir: str,
    output_path: Path | None,
) -> None:
    """Export SESSION_ID as a versioned datasight session archive."""
    project_root = str(Path(project_dir).resolve())
    session_data = _load_session(project_root, session_id)
    resolved_output_path = output_path or Path(f"{session_id}.zip")

    try:
        write_session_archive(
            output=resolved_output_path,
            session_id=session_id,
            conversation=session_data,
        )
    except ValueError as err:
        raise click.ClickException(str(err)) from err

    click.echo(f"Session archive exported to {resolved_output_path}")


@click.command(name="import")
@click.argument("archive_path", type=click.Path(exists=True, dir_okay=False, path_type=Path))
@_PROJECT_DIR_OPT
@click.option(
    "--session-id",
    default=None,
    help="Import under this session ID instead of the archived ID.",
)
@click.option("--overwrite", is_flag=True, help="Replace an existing session with the same ID.")
def session_import(
    archive_path: Path,
    project_dir: str,
    session_id: str | None,
    overwrite: bool,
) -> None:
    """Import a datasight session archive into PROJECT_DIR."""
    target_root = Path(project_dir).resolve()
    try:
        # Pass the path through so import_session_archive streams from
        # disk instead of materializing the whole archive in memory.
        result = import_session_archive(
            archive=archive_path,
            project_dir=str(target_root),
            session_id=session_id,
            overwrite=overwrite,
        )
    except ValueError as err:
        raise click.ClickException(str(err)) from err

    click.echo(f"Imported session {result['session_id']} into {target_root}")


session.add_command(session_list)
session.add_command(session_export)
session.add_command(session_import)
