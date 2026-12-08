"""CLI command module."""

import asyncio
import json
from pathlib import Path
from typing import Any

import rich_click as click

from datasight.cli_helpers import format_epilog, open_cli_project_db, resolve_settings
from datasight.dashboard_template import (
    TemplateError,
    apply_template,
    build_template,
    delete_template,
    list_templates,
    load_template,
    resolve_variables,
    save_template,
)
from datasight.user_store import DashboardStore, ProjectDB, TemplateStore
from datasight.web.hosted import local_user

_PROJECT_DIR_OPT = click.option(
    "--project-dir",
    "project_dir",
    type=click.Path(exists=True, file_okay=False),
    default=".",
    help="Project directory (default: cwd).",
)


def _owner_opt(help_text: str):
    return click.option("--owner", default=None, help=f"{help_text} Defaults to the current user.")


def _open_db(project_dir: str, *, read_only: bool) -> ProjectDB:
    return open_cli_project_db(str(Path(project_dir).resolve()), read_only=read_only)


@click.group(
    epilog=format_epilog(
        """
        Examples:

            datasight templates save generation-dashboard
            datasight templates list
            datasight templates apply generation-dashboard --output out.html
        """
    )
)
def templates():
    """Save and re-apply dashboards as templates across datasets.

    Templates capture dashboard cards from the web UI so the same SQL and
    charts can be applied to another dataset with matching tables.
    """


def _load_project_dashboard(db: ProjectDB, owner: str) -> dict[str, Any]:
    dashboard = DashboardStore(db, owner).get_all()
    if not dashboard["items"]:
        msg = f"No dashboard found for {owner}. Build a dashboard in the web UI first."
        raise click.ClickException(msg)
    return dashboard


def _resolve_project_duckdb(project_dir: str) -> Path | None:
    """Return the project's DuckDB path if it has one configured, else None.

    Loads the project's `.env` (without polluting the global env), inspects
    DB_MODE/DB_PATH, and returns an absolute path when the project uses
    DuckDB. Returns None for non-DuckDB backends or when nothing is set —
    callers are then responsible for supplying every required table via
    --table.
    """
    from dotenv import dotenv_values

    from datasight.config import normalize_db_mode

    proj = Path(project_dir).resolve()
    env_file = proj / ".env"
    values = dotenv_values(env_file) if env_file.exists() else {}
    # Match datasight's own default: empty/missing DB_MODE means duckdb.
    mode = normalize_db_mode((values.get("DB_MODE") or "").strip() or "duckdb")
    if mode != "duckdb":
        return None
    path = (values.get("DB_PATH") or "").strip()
    if not path:
        # Fall back to the conventional location so `datasight generate`'s
        # default output is picked up even if DB_PATH wasn't written.
        fallback = proj / "database.duckdb"
        return fallback if fallback.exists() else None
    db_path = Path(path)
    if not db_path.is_absolute():
        db_path = proj / db_path
    db_path = db_path.resolve()
    return db_path if db_path.exists() else None


@click.command(
    name="save",
    epilog=format_epilog(
        """
        Examples:

            datasight templates save generation-dashboard
            datasight templates save generation-dashboard --description "Monthly generation cards"
            datasight templates save generation-dashboard --table generation_fuel --overwrite
            datasight templates save by-scenario --var SCENARIO=reference
        """
    ),
)
@click.argument("name")
@_PROJECT_DIR_OPT
@click.option("--description", default=None, help="Template description.")
@click.option(
    "--table",
    "required_tables",
    multiple=True,
    help=(
        "Table the template requires. Repeat once per table. "
        "When omitted, tables are inferred from each card's SQL."
    ),
)
@click.option(
    "--var",
    "variables",
    multiple=True,
    help=(
        "Declare a template variable: --var NAME=VALUE. Every occurrence "
        "of VALUE in each card's SQL is rewritten to {{NAME}}, and NAME "
        "becomes a placeholder that must be resolved at apply time."
    ),
)
@click.option(
    "--var-from-filename",
    "variable_regexes",
    multiple=True,
    help=(
        "Attach a filename-extraction regex to a variable: "
        "--var-from-filename NAME=REGEX. At apply time the regex is run "
        "against each input parquet's filename and its first capture group "
        "(or whole match) becomes the variable value. Use with --var to "
        "also set the save-time literal and default."
    ),
)
@click.option("--overwrite", is_flag=True, help="Replace an existing template.")
@_owner_opt("User whose dashboard to save, and who owns the template.")
def template_save(
    name: str,
    project_dir: str,
    description: str | None,
    required_tables: tuple[str, ...],
    variables: tuple[str, ...],
    variable_regexes: tuple[str, ...],
    overwrite: bool,
    owner: str | None,
):
    """Save the current project dashboard as a reusable template.

    The dashboard must already exist in the project, usually from building
    and saving cards in the web UI.
    """
    var_defs: dict[str, dict[str, str]] = {}
    for raw in variables:
        if "=" not in raw:
            msg = f"Invalid --var value {raw!r}. Expected NAME=VALUE."
            raise click.ClickException(msg)
        key, _, value = raw.partition("=")
        key = key.strip()
        value = value.strip()
        if not key or not value:
            msg = f"Invalid --var value {raw!r}. Expected NAME=VALUE."
            raise click.ClickException(msg)
        var_defs[key] = {"name": key, "default": value}
    for raw in variable_regexes:
        if "=" not in raw:
            msg = f"Invalid --var-from-filename value {raw!r}. Expected NAME=REGEX."
            raise click.ClickException(msg)
        key, _, regex = raw.partition("=")
        key = key.strip()
        if not key or not regex:
            msg = f"Invalid --var-from-filename value {raw!r}. Expected NAME=REGEX."
            raise click.ClickException(msg)
        var_defs.setdefault(key, {"name": key, "default": ""})["from_filename"] = regex

    owner = owner or local_user()
    db = _open_db(project_dir, read_only=False)
    dashboard = _load_project_dashboard(db, owner)
    try:
        template_obj = build_template(
            name,
            dashboard,
            required_tables=list(required_tables) or None,
            description=description,
            variables=list(var_defs.values()) or None,
        )
        save_template(template_obj, TemplateStore(db, owner), overwrite=overwrite)
    except TemplateError as err:
        raise click.ClickException(str(err)) from err

    click.echo(f"Saved template {name!r} for {owner}")
    click.echo(f"  required_tables: {', '.join(template_obj['required_tables'])}")
    click.echo(f"  cards: {len(template_obj['items'])}")
    if template_obj.get("variables"):
        names = ", ".join(v["name"] for v in template_obj["variables"])
        click.echo(f"  variables: {names}")


@click.command(
    name="list",
    epilog=format_epilog(
        """
        Example:

            datasight templates list
        """
    ),
)
@_PROJECT_DIR_OPT
def template_list(project_dir: str):
    """List dashboard templates saved in this project, by every user."""
    from rich import box
    from rich.console import Console
    from rich.table import Table

    entries = list_templates(TemplateStore(_open_db(project_dir, read_only=True), None))
    if not entries:
        click.echo(f"No templates in {project_dir}.")
        return

    table = Table(box=box.ROUNDED)
    table.add_column("Name", no_wrap=True)
    table.add_column("Owner", no_wrap=True)
    table.add_column("Required tables", overflow="fold")
    table.add_column("Cards", justify="right", no_wrap=True)
    table.add_column("Description", overflow="fold")

    for entry in entries:
        table.add_row(
            entry["name"],
            entry["owner"],
            ", ".join(entry["required_tables"]) or "[dim]—[/dim]",
            str(entry["cards"]),
            entry["description"] or "[dim]—[/dim]",
        )

    Console().print(table)
    click.echo(f"\n{len(entries)} template(s) in {project_dir}")


@click.command(
    name="show",
    epilog=format_epilog(
        """
        Example:

            datasight templates show generation-dashboard
        """
    ),
)
@click.argument("name")
@_PROJECT_DIR_OPT
@_owner_opt("User whose template to show.")
def template_show(name: str, project_dir: str, owner: str | None):
    """Print a saved template as JSON."""
    store = TemplateStore(_open_db(project_dir, read_only=True), owner or local_user())
    try:
        data = load_template(name, store)
    except TemplateError as err:
        raise click.ClickException(str(err)) from err
    click.echo(json.dumps(data, indent=2))


@click.command(
    name="apply",
    epilog=format_epilog(
        """
        Examples:

            # Render once, mapping one required table to a parquet file
            datasight templates apply generation-by-fuel \\
                --table generation_fuel=data/generation.parquet \\
                --output generation.html

            # Render once per matching parquet, writing one HTML per file
            datasight templates apply generation-by-fuel \\
                --table 'generation_fuel=data/*.parquet' \\
                --export-dir out/
        """
    ),
)
@click.argument("name")
@_PROJECT_DIR_OPT
@click.option(
    "--table",
    "table_mappings",
    multiple=True,
    help=(
        "Map a required table to a parquet file: --table NAME=PATH. "
        "Repeat per table. One mapping may use a glob to iterate the "
        "template across many files. Tables not mapped here are looked "
        "up in the project's DuckDB."
    ),
)
@click.option(
    "--output",
    "output_path",
    type=click.Path(dir_okay=False),
    default=None,
    help="HTML output path for a single-shot run (no globbing).",
)
@click.option(
    "--export-dir",
    "export_dir",
    type=click.Path(file_okay=False),
    default=None,
    help="Directory for per-file HTML output when a --table mapping globs.",
)
@click.option(
    "--var",
    "var_overrides",
    multiple=True,
    help=(
        "Override a template variable: --var NAME=VALUE. Takes precedence "
        "over the variable's filename-derived value and default."
    ),
)
@click.option(
    "--fail-fast",
    is_flag=True,
    help="Stop on the first failure instead of continuing.",
)
@_owner_opt("User whose template to apply.")
def template_apply(  # noqa: C901
    name: str,
    project_dir: str,
    table_mappings: tuple[str, ...],
    output_path: str | None,
    export_dir: str | None,
    var_overrides: tuple[str, ...],
    fail_fast: bool,
    owner: str | None,
):
    """Apply a saved template to parquet files and export HTML dashboards.

    Each required table is registered as a view inside an in-memory DuckDB
    connection. Tables not passed via --table fall back to the project's
    own DuckDB (from .env DB_PATH) — so fixed lookup tables like ``plants``
    don't need to be re-supplied. A single --table mapping may use a shell
    glob, in which case the template is applied once per matching file and
    written to --export-dir.
    """
    import glob

    store = TemplateStore(_open_db(project_dir, read_only=True), owner or local_user())
    try:
        template_obj = load_template(name, store)
    except TemplateError as err:
        raise click.ClickException(str(err)) from err

    cli_var_overrides: dict[str, str] = {}
    for raw in var_overrides:
        if "=" not in raw:
            msg = f"Invalid --var value {raw!r}. Expected NAME=VALUE."
            raise click.ClickException(msg)
        key, _, value = raw.partition("=")
        key = key.strip()
        if not key:
            msg = f"Invalid --var value {raw!r}. Expected NAME=VALUE."
            raise click.ClickException(msg)
        cli_var_overrides[key] = value

    base_db = _resolve_project_duckdb(project_dir)
    settings, _ = resolve_settings(project_dir)

    parsed: dict[str, str] = {}
    for mapping in table_mappings:
        if "=" not in mapping:
            msg = f"Invalid --table value {mapping!r}. Expected NAME=PATH."
            raise click.ClickException(msg)
        key, _, value = mapping.partition("=")
        key = key.strip()
        value = value.strip()
        if not key or not value:
            msg = f"Invalid --table value {mapping!r}. Expected NAME=PATH."
            raise click.ClickException(msg)
        if key in parsed:
            msg = f"Duplicate --table mapping for {key!r}."
            raise click.ClickException(msg)
        parsed[key] = value

    rotating_name: str | None = None
    rotating_paths: list[str] = []
    fixed: dict[str, str] = {}
    for key, value in parsed.items():
        is_glob = any(ch in value for ch in "*?[")
        if is_glob:
            matches = sorted(glob.glob(value))
            if not matches:
                msg = f"No files match --table {key}={value!r}."
                raise click.ClickException(msg)
            if rotating_name is not None:
                msg = (
                    f"Only one --table mapping may glob. Both {rotating_name!r} and {key!r} glob."
                )
                raise click.ClickException(msg)
            rotating_name = key
            rotating_paths = matches
            continue
        if not Path(value).exists():
            msg = f"File not found for --table {key}: {value}"
            raise click.ClickException(msg)
        fixed[key] = value

    required = list(template_obj.get("required_tables") or [])
    attached_base_tables: set[str] = set()
    if base_db:
        import duckdb

        with duckdb.connect(":memory:") as peek:
            escaped_db = str(Path(base_db).resolve()).replace("'", "''")
            peek.execute(f"ATTACH '{escaped_db}' AS peek (READ_ONLY)")
            rows = peek.execute(
                "SELECT table_name FROM information_schema.tables "
                "WHERE table_catalog = 'peek' AND table_schema = 'main'"
            ).fetchall()
            attached_base_tables = {str(r[0]) for r in rows}

    supplied = set(fixed) | ({rotating_name} if rotating_name else set()) | attached_base_tables
    missing = [t for t in required if t not in supplied]
    if missing:
        if base_db is None:
            hint = (
                "No project DuckDB was detected (checked .env DB_PATH and "
                f"{Path(project_dir).resolve() / 'database.duckdb'}). "
                "Pass --table NAME=PATH for each missing table, or configure "
                "DB_MODE=duckdb and DB_PATH in the project's .env."
            )
        else:
            hint = (
                f"Project DuckDB {base_db} is attached but does not contain "
                f"these tables. Pass --table NAME=PATH or add them to the DB."
            )
        raise click.ClickException(
            "Required tables not provided: " + ", ".join(missing) + ". " + hint
        )

    if output_path and export_dir:
        msg = "Pass either --output or --export-dir, not both."
        raise click.ClickException(msg)

    if rotating_name is None and export_dir and not output_path:
        # No glob, but --export-dir was given. Promote a single non-globbed
        # mapping into the rotating slot so its stem names the output file.
        if len(fixed) != 1:
            msg = (
                "--export-dir needs exactly one --table mapping (or a glob) "
                "to derive the output filename. "
                f"Got {len(fixed)} mappings — use --output PATH instead."
            )
            raise click.ClickException(msg)
        rotating_name, rotating_value = next(iter(fixed.items()))
        rotating_paths = [rotating_value]
        fixed.pop(rotating_name)

    if rotating_name is None:
        if not output_path:
            msg = (
                "Single-shot runs need --output PATH (or --export-dir DIR "
                "to derive the filename from the input)."
            )
            raise click.ClickException(msg)
        out_path = Path(output_path).resolve()

        try:
            variable_values = resolve_variables(
                template_obj, filename=None, overrides=cli_var_overrides
            )
        except TemplateError as err:
            raise click.ClickException(str(err)) from err

        async def single_run():
            return [
                await apply_template(
                    template_obj,
                    out_path,
                    sources=fixed,
                    base_db=base_db,
                    variables=variable_values,
                    street_basemap=settings.app.street_basemap,
                )
            ]

        results = asyncio.run(single_run())
    else:
        if not export_dir and not (output_path and len(rotating_paths) == 1):
            msg = "Batch mode (a --table mapping with multiple matches) needs --export-dir DIR."
            raise click.ClickException(msg)
        out_dir = Path(export_dir).resolve() if export_dir else None
        if out_dir:
            out_dir.mkdir(parents=True, exist_ok=True)
        fixed_output = Path(output_path).resolve() if output_path else None

        async def batch_run():
            from datasight.dashboard_template import ApplyResult

            batch_results: list[ApplyResult] = []
            for path in rotating_paths:
                stem = Path(path).stem
                if fixed_output is not None:
                    out_file = fixed_output
                else:
                    assert out_dir is not None  # guarded above
                    out_file = out_dir / f"{stem}.html"
                sources = dict(fixed)
                sources[rotating_name] = path
                try:
                    per_file_vars = resolve_variables(
                        template_obj, filename=path, overrides=cli_var_overrides
                    )
                except TemplateError as err:
                    result = ApplyResult(
                        label=Path(path).name, output=None, ok=False, error=str(err)
                    )
                    batch_results.append(result)
                    click.echo(f"  FAIL {path} — {err}", err=True)
                    if fail_fast:
                        break
                    continue
                result = await apply_template(
                    template_obj,
                    out_file,
                    sources=sources,
                    base_db=base_db,
                    variables=per_file_vars,
                    street_basemap=settings.app.street_basemap,
                )
                batch_results.append(result)
                if result.ok:
                    click.echo(f"  ok   {path} -> {out_file}")
                else:
                    reason = result.error or "; ".join(
                        f"card {c.idx} ({c.title}): {c.error}" for c in result.cards if not c.ok
                    )
                    click.echo(f"  FAIL {path} — {reason}", err=True)
                    if fail_fast:
                        break
            return batch_results

        results = asyncio.run(batch_run())

    failed = sum(1 for r in results if not r.ok)
    if rotating_name is None:
        only = results[0]
        if only.ok:
            click.echo(f"Wrote {only.output}")
        else:
            reason = only.error or "; ".join(
                f"card {c.idx} ({c.title}): {c.error}" for c in only.cards if not c.ok
            )
            click.echo(f"FAIL: {reason}", err=True)
    else:
        click.echo(
            f"Applied {name!r} to {len(results)} file(s): "
            f"{len(results) - failed} succeeded, {failed} failed."
        )
    if failed:
        raise SystemExit(1)


@click.command(
    name="delete",
    epilog=format_epilog(
        """
        Example:

            datasight templates delete generation-dashboard
        """
    ),
)
@click.argument("name")
@_PROJECT_DIR_OPT
@_owner_opt("User whose template to delete.")
def template_delete(name: str, project_dir: str, owner: str | None):
    """Delete a saved template."""
    store = TemplateStore(_open_db(project_dir, read_only=False), owner or local_user())
    try:
        removed = delete_template(name, store)
    except TemplateError as err:
        raise click.ClickException(str(err)) from err
    if not removed:
        msg = f"Template {name!r} not found."
        raise click.ClickException(msg)
    click.echo(f"Deleted template {name!r}.")


templates.add_command(template_save)
templates.add_command(template_list)
templates.add_command(template_show)
templates.add_command(template_apply)
templates.add_command(template_delete)
