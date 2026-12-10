"""Tests for running ``datasight ask`` against projects stored in S3.

S3 itself is not exercised here; these cover path handling, the attached-catalog
code path (using a local file in place of an ``s3://`` object), and the
output options the Lambda handler relies on.
"""

import json
from types import SimpleNamespace

import duckdb
import pandas as pd
from click.testing import CliRunner

from datasight.cli import cli
from datasight.config import join_project_path, read_project_text
from datasight.runner import DuckDBRunner
from datasight.schema import introspect_schema


def test_join_project_path():
    assert join_project_path("s3://bucket/proj", "db.duckdb") == "s3://bucket/proj/db.duckdb"
    assert join_project_path("s3://bucket/proj/", "db.duckdb") == "s3://bucket/proj/db.duckdb"
    assert join_project_path("s3://bucket/proj", "s3://other/x.duckdb") == "s3://other/x.duckdb"
    assert join_project_path("/data/proj", "db.duckdb") == "/data/proj/db.duckdb"
    assert join_project_path("/data/proj", "/abs/db.duckdb") == "/abs/db.duckdb"


def test_read_project_text_local(tmp_path):
    (tmp_path / "queries.yaml").write_text("- question: q\n", encoding="utf-8")
    assert read_project_text(str(tmp_path / "queries.yaml")) == "- question: q\n"
    assert read_project_text(str(tmp_path / "missing.yaml")) is None


async def test_attached_catalog_introspection(monkeypatch, test_duckdb_path):
    """Tables are discovered through ``ATTACH ... AS project; USE project``."""
    monkeypatch.setattr("datasight.runner.is_s3_path", lambda path: True)
    monkeypatch.setattr("datasight.runner.connect_duckdb_s3", lambda env=None: duckdb.connect())
    runner = DuckDBRunner(test_duckdb_path)
    try:
        tables = await introspect_schema(runner.run_sql, runner=runner)
        assert sorted(t.name for t in tables) == ["orders", "products"]
        df = await runner.run_sql("SELECT COUNT(*) AS n FROM orders")
        assert df["n"].iloc[0] == 10
    finally:
        runner.close()


def _fake_result(question: str) -> SimpleNamespace:
    return SimpleNamespace(
        text=f"Coal led net generation. ({question})",
        tool_results=[
            SimpleNamespace(
                df=pd.DataFrame({"energy_source_code": ["COL"], "net_generation_mwh": [42]}),
                plotly_spec=None,
                meta={
                    "turn_id": "t1",
                    "tool": "run_sql",
                    "sql": "SELECT 1",
                    "row_count": 1,
                },
            )
        ],
        api_calls=1,
        total_input_tokens=10,
        total_output_tokens=5,
        total_cache_creation_input_tokens=0,
        total_cache_read_input_tokens=0,
        total_elapsed_seconds=1.0,
    )


def _stub_pipeline(monkeypatch):
    async def fake_run_ask_pipeline(**kwargs):
        return _fake_result(kwargs["question"])

    monkeypatch.setattr("datasight.cli.run_ask_pipeline", fake_run_ask_pipeline)


def test_ask_format_text_prints_only_answer(monkeypatch, project_dir):
    _stub_pipeline(monkeypatch)
    result = CliRunner().invoke(
        cli, ["ask", "Top fuel?", "--project-dir", project_dir, "--format", "text"]
    )
    assert result.exit_code == 0, result.output
    assert "Coal led net generation." in result.output
    assert "net_generation_mwh" not in result.output


def test_ask_format_text_still_exports_chart(monkeypatch, project_dir, tmp_path):
    async def fake_run_ask_pipeline(**kwargs):
        result = _fake_result(kwargs["question"])
        result.tool_results[0].plotly_spec = {"data": [], "layout": {}}
        return result

    monkeypatch.setattr("datasight.cli.run_ask_pipeline", fake_run_ask_pipeline)
    chart = tmp_path / "chart.json"
    result = CliRunner().invoke(
        cli,
        [
            "ask",
            "Top fuel?",
            "--project-dir",
            project_dir,
            "--format",
            "text",
            "--chart-format",
            "json",
            "-o",
            str(chart),
        ],
    )
    assert result.exit_code == 0, result.output
    assert json.loads(chart.read_text(encoding="utf-8")) == {"data": [], "layout": {}}
    assert "net_generation_mwh" not in result.output


def test_ask_provenance_file(monkeypatch, project_dir, tmp_path):
    _stub_pipeline(monkeypatch)
    prov = tmp_path / "prov.json"
    result = CliRunner().invoke(
        cli,
        ["ask", "Top fuel?", "--format", "text"],
        env={"DATASIGHT_PROJECT_DIR": project_dir, "DATASIGHT_PROVENANCE_FILE": str(prov)},
    )
    assert result.exit_code == 0, result.output
    assert "Coal led net generation." in result.output
    record = json.loads(prov.read_text(encoding="utf-8"))
    assert record["question"] == "Top fuel?"
    assert record["answer"].startswith("Coal led net generation.")
    assert record["tools"][0]["sql"] == "SELECT 1"


def test_ask_provenance_file_rejects_batch(project_dir, tmp_path):
    questions = tmp_path / "q.txt"
    questions.write_text("Top fuel?\n", encoding="utf-8")
    result = CliRunner().invoke(
        cli,
        [
            "ask",
            "--file",
            str(questions),
            "--project-dir",
            project_dir,
            "--provenance-file",
            str(tmp_path / "p.json"),
        ],
    )
    assert result.exit_code != 0
    assert "--provenance-file" in result.output


def test_ask_missing_local_project_dir(tmp_path):
    result = CliRunner().invoke(cli, ["ask", "q", "--project-dir", str(tmp_path / "nope")])
    assert result.exit_code != 0
    assert "project directory not found" in result.output


def test_connect_duckdb_s3_uses_given_env(monkeypatch):
    """Hosted mode passes the project's .env, which is not in os.environ."""
    sql: list[str] = []
    seen: dict = {}

    class FakeConn:
        def load_extension(self, name):
            pass

        def execute(self, statement):
            sql.append(statement)

    def fake_connect(config):
        seen.update(config)
        return FakeConn()

    monkeypatch.setattr("datasight.runner.duckdb.connect", fake_connect)
    monkeypatch.delenv("AWS_ACCESS_KEY_ID", raising=False)
    from datasight.runner import connect_duckdb_s3

    env = {
        "AWS_ACCESS_KEY_ID": "AKIA",
        "AWS_SECRET_ACCESS_KEY": "it's",
        "AWS_REGION": "us-west-2",
        "DUCKDB_EXTENSION_DIRECTORY": "/opt/ext",
    }
    connect_duckdb_s3(env)
    assert seen == {"extension_directory": "/opt/ext"}
    assert sql == ["CREATE SECRET (TYPE s3, KEY_ID 'AKIA', SECRET 'it''s', REGION 'us-west-2')"]

    sql.clear()
    connect_duckdb_s3({})
    assert sql == ["CREATE SECRET (TYPE s3, PROVIDER credential_chain)"]

    # Keys already in the process env: the chain sees them and ~/.aws/config's region.
    sql.clear()
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "AKIA")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "it's")
    connect_duckdb_s3(env)
    assert sql == ["CREATE SECRET (TYPE s3, PROVIDER credential_chain)"]
