"""Shared helpers used by both ``datasight.cli`` and its subcommand modules.

Subcommand modules under ``datasight.cli_commands`` were originally
importing these helpers from ``datasight.cli``, which made the static
import graph cyclic (``cli`` registers its subcommands, and the
subcommands turned around and imported helpers from ``cli``). The
runtime didn't care — ``_register_commands`` is lazy — but CodeQL
flagged the cycle and any new subcommand inherits the issue.

Pulling these tiny helpers into a dedicated module that imports nothing
from the CLI package breaks the back-edge for callers that switch over.
"""

from __future__ import annotations

import os
import sqlite3
from textwrap import dedent

import click

from datasight.settings import Settings, load_global_env
from datasight.user_store import ProjectDB, StoreError, open_project_db
from datasight.web.hosted import is_hosted, local_user


def format_epilog(text: str) -> str:
    """Normalize Click epilog text defined in indented decorators."""
    # Rich Click reflows epilog paragraphs. Treat each authored line as
    # its own paragraph so examples remain scannable in terminal help.
    return "\n\n".join(line.rstrip() for line in dedent(text).strip().splitlines())


def resolve_settings(
    project_dir: str,
    model_override: str | None = None,
) -> tuple[Settings, str]:
    """Load settings from a project directory and apply CLI overrides.

    Parameters
    ----------
    project_dir:
        Path to the project directory containing ``.env``.
    model_override:
        Optional model name to override the value from settings.

    Returns
    -------
    Tuple of ``(settings, resolved_model)``.
    """
    from dotenv import load_dotenv

    env_path = os.path.join(project_dir, ".env")
    if os.path.exists(env_path):
        load_dotenv(env_path, override=False)
    load_global_env(override=False)
    settings = Settings.from_env()
    resolved_model = model_override if model_override else settings.llm.model
    return settings, resolved_model


def resolve_db_path(settings: Settings, project_dir: str) -> str:
    """Resolve the configured database path, making relative paths absolute.

    Returns an empty string for non-file backends so callers can pass
    the result straight through to APIs that accept ``""`` as "no path."
    """
    if settings.database.mode not in ("duckdb", "sqlite"):
        return ""
    from datasight.config import join_project_path

    return join_project_path(project_dir, settings.database.path)


def open_cli_project_db(project_dir: str, *, read_only: bool = False) -> ProjectDB:
    """Open a project's user store for a CLI command, importing legacy JSON files first.

    Outside hosted mode, legacy files are imported under the local user. In
    hosted mode the command fails with the ``datasight migrate`` command to run.
    Commands that only read pass ``read_only`` so they work on projects the
    caller can't write to, and don't create a database where there is none.
    """
    try:
        return open_project_db(
            project_dir,
            auto_migrate_owner=None if is_hosted() else local_user(),
            read_only=read_only,
        )
    except StoreError as e:
        raise click.ClickException(str(e)) from e
    except (sqlite3.Error, OSError) as e:
        msg = f"Cannot open {project_dir}/.datasight/datasight.db: {e}"
        raise click.ClickException(msg) from e
