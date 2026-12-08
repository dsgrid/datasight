"""CLI command module."""

from pathlib import Path

import rich_click as click

from datasight.cli_helpers import format_epilog


@click.command(
    name="migrate",
    epilog=format_epilog(
        """
        Examples:

            datasight migrate --dry-run
            datasight migrate --project-dir /data/eia --owner jdoe
        """
    ),
)
@click.option(
    "--project-dir",
    type=click.Path(exists=True, file_okay=False),
    default=".",
    help="Project directory whose .datasight/ JSON files to migrate.",
)
@click.option(
    "--owner",
    default=None,
    help="User who owns the migrated content. Defaults to the current user.",
)
@click.option("--dry-run", is_flag=True, help="Report what would be migrated; write nothing.")
@click.option(
    "--skip-bad",
    is_flag=True,
    help="Migrate the readable files and leave unreadable ones in place.",
)
def migrate(project_dir: str, owner: str | None, dry_run: bool, skip_bad: bool) -> None:
    """Move user content from .datasight/ files into datasight.db.

    Earlier versions kept conversations, bookmarks, reports, the dashboard,
    dashboard templates and the query log as files under .datasight/. They are
    imported in one transaction under OWNER, keeping their IDs, and the
    files then move to .datasight/legacy-json/. To roll back, delete
    .datasight/datasight.db and move the files back.
    """
    from datasight.user_store import DB_NAME, StoreError, migrate_legacy_json
    from datasight.web.hosted import local_user, valid_user

    owner = owner or local_user()
    if not valid_user(owner):
        msg = f"Invalid owner name: {owner!r}"
        raise click.ClickException(msg)
    try:
        report = migrate_legacy_json(
            Path(project_dir).resolve(), owner=owner, dry_run=dry_run, skip_bad=skip_bad
        )
    except StoreError as e:
        raise click.ClickException(str(e)) from e

    if report.already_migrated:
        click.echo(f"{DB_NAME} already exists; nothing to do.")
        return
    for path, error in report.bad_files:
        click.echo(f"Left in place, unreadable: {path} ({error})", err=True)
    verb = "Would migrate" if dry_run else "Migrated"
    click.echo(f"{verb} for {owner}: {report.summary()}")
