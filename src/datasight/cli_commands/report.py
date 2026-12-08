"""CLI command module."""

import asyncio
from pathlib import Path

import rich_click as click

from datasight.config import create_sql_runner_from_settings

from datasight import cli
from datasight.cli_helpers import format_epilog


@click.group(
    epilog=format_epilog(
        """
        Examples:

            datasight report list
            datasight report run 1
            datasight report run 1 --format csv -o report.csv
            datasight report delete 1
        """
    )
)
def report():
    """Manage saved reports.

    Reports are saved from the web UI and can be listed, re-run against
    fresh data, exported, or deleted from the CLI.
    """


@click.command(
    name="list",
    epilog=format_epilog(
        """
        Example:

            datasight report list
        """
    ),
)
@click.option(
    "--project-dir",
    type=click.Path(exists=True),
    default=".",
    help="Project directory.",
)
def report_list(project_dir):
    """List all saved reports."""
    from rich import box
    from rich.console import Console
    from rich.table import Table

    from datasight.cli_helpers import open_cli_project_db
    from datasight.user_store import ReportStore

    project_dir = str(Path(project_dir).resolve())
    store = ReportStore(open_cli_project_db(project_dir, read_only=True), None)
    reports = store.list_all()

    if not reports:
        click.echo("No saved reports.")
        return

    console = Console()
    table = Table(box=box.ROUNDED)
    table.add_column("ID", justify="right", no_wrap=True)
    table.add_column("Name", min_width=20)
    table.add_column("Owner", no_wrap=True)
    table.add_column("Tool", no_wrap=True)
    table.add_column("SQL", min_width=40, overflow="fold")

    for r in reports:
        sql_preview = r["sql"][:80] + ("..." if len(r["sql"]) > 80 else "")
        table.add_row(str(r["id"]), r.get("name", ""), r["owner"], r["tool"], sql_preview)

    console.print(table)
    click.echo(f"\n{len(reports)} report(s)")


@click.command(
    name="run",
    epilog=format_epilog(
        """
        Examples:

            datasight report run 1
            datasight report run 1 --format csv -o report.csv
            datasight report run 2 --chart-format html -o chart.html
        """
    ),
)
@click.argument("report_id", type=int)
@click.option(
    "--project-dir",
    type=click.Path(exists=True),
    default=".",
    help="Project directory containing .env and config files.",
)
@click.option(
    "--format",
    "output_format",
    type=click.Choice(["table", "csv", "json"]),
    default="table",
    help="Output format for query results (default: table).",
)
@click.option(
    "--chart-format",
    type=click.Choice(["html", "json"]),
    default=None,
    help="Save chart output in this format (requires --output).",
)
@click.option(
    "--output",
    "-o",
    "output_path",
    type=click.Path(),
    default=None,
    help="Output file path for chart or data export.",
)
def report_run(report_id, project_dir, output_format, chart_format, output_path):  # noqa: C901
    """Re-execute a saved report against fresh data.

    REPORT_ID is the numeric ID shown by 'datasight report list'.
    """

    from rich.console import Console

    from datasight.agent import execute_tool
    from datasight.cli_helpers import open_cli_project_db
    from datasight.user_store import ReportStore

    project_dir = str(Path(project_dir).resolve())
    settings, _ = cli.resolve_settings(project_dir)

    store = ReportStore(open_cli_project_db(project_dir, read_only=True), None)
    report_data = store.get(report_id)
    if report_data is None:
        click.echo(f"Report {report_id} not found.", err=True)
        raise SystemExit(1)

    sql_runner = create_sql_runner_from_settings(settings.database, project_dir)
    console = Console()
    console.print(f"[dim]Running report: {report_data.get('name', report_data['sql'][:60])}[/dim]")

    tool_input: dict[str, object] = {
        "sql": report_data["sql"],
        "title": report_data.get("name", "Report"),
    }
    if "plotly_spec" in report_data:
        tool_input["plotly_spec"] = report_data["plotly_spec"]

    result = asyncio.run(
        execute_tool(
            report_data["tool"],
            tool_input,
            run_sql=sql_runner.run_sql,
            dialect=settings.database.sql_dialect,
        )
    )

    if result.df is not None and not result.df.empty:
        match output_format:
            case "csv":
                cli.write_or_print(
                    result.df.to_csv(index=False), output_path if not chart_format else None
                )
            case "json":
                json_output = result.df.to_json(orient="records", indent=2)
                assert json_output is not None
                cli.write_or_print(
                    json_output,
                    output_path if not chart_format else None,
                )
            case _:
                from rich import box
                from rich.table import Table as RichTable

                output_console = Console(record=bool(output_path and not chart_format))
                rt = RichTable(box=box.ROUNDED)
                for col in result.df.columns:
                    rt.add_column(str(col))
                for _, row in result.df.head(50).iterrows():
                    rt.add_row(*[str(v) for v in row])
                output_console.print(rt)
                if len(result.df) > 50:
                    output_console.print(f"[dim]... showing 50 of {len(result.df)} rows[/dim]")
                if output_path and not chart_format:
                    cli.write_or_print(output_console.export_text(), output_path)

    if result.plotly_spec and chart_format:
        import json as json_mod

        if chart_format == "json":
            output = json_mod.dumps(result.plotly_spec, indent=2)
        else:
            from datasight.chart import build_chart_html

            output = build_chart_html(
                result.plotly_spec,
                report_data.get("name", "Report"),
                street_basemap=settings.app.street_basemap,
            )

        if output_path:
            Path(output_path).write_text(output, encoding="utf-8")
            click.echo(f"Chart saved to {output_path}")
        else:
            click.echo(output)
    elif result.result_text and result.df is None:
        click.echo(result.result_text, err=True)


@click.command(
    name="delete",
    epilog=format_epilog(
        """
        Example:

            datasight report delete 1
        """
    ),
)
@click.argument("report_id", type=int)
@click.option(
    "--project-dir",
    type=click.Path(exists=True),
    default=".",
    help="Project directory.",
)
def report_delete(report_id, project_dir):
    """Delete a saved report.

    REPORT_ID is the numeric ID shown by 'datasight report list'.
    """
    from datasight.cli_helpers import open_cli_project_db
    from datasight.user_store import ReportStore

    project_dir = str(Path(project_dir).resolve())
    db = open_cli_project_db(project_dir)
    found = ReportStore(db, None).get(report_id)
    if found is None:
        click.echo(f"Report {report_id} not found.", err=True)
        raise SystemExit(1)
    ReportStore(db, found["owner"]).delete(report_id)
    click.echo(f"Report {report_id} deleted.")


report.add_command(report_list)
report.add_command(report_run)
report.add_command(report_delete)
