"""Tests for the Lambda handler in ``docker/lambda_handler.py``.

boto3 and the datasight subprocess are stubbed; nothing touches AWS or an LLM.
"""

import importlib.util
import json
import subprocess
import sys
import types
from pathlib import Path
from types import SimpleNamespace

import pytest

HANDLER_PATH = Path(__file__).parents[1] / "docker" / "lambda_handler.py"


class _FakeS3:
    def __init__(self):
        self.puts: list[dict] = []

    def put_object(self, **kwargs):
        self.puts.append(kwargs)


@pytest.fixture
def handler_module(monkeypatch):
    fake_s3 = _FakeS3()
    monkeypatch.setitem(sys.modules, "boto3", types.SimpleNamespace(client=lambda name: fake_s3))
    spec = importlib.util.spec_from_file_location("lambda_handler", HANDLER_PATH)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module, fake_s3


def _context():
    return SimpleNamespace(aws_request_id="req-1", get_remaining_time_in_millis=lambda: 60_000)


@pytest.mark.parametrize(
    "event",
    [
        {"project_dir": "/local/path", "command": "datasight ask q"},
        {"project_dir": "s3://", "command": "datasight ask q"},
        {"project_dir": "s3://b/p"},
        {"project_dir": "s3://b/p", "command": "datasight run"},
        {"project_dir": "s3://b/p", "command": "rm -rf /"},
        {"project_dir": "s3://b/p", "command": "datasight ask 'unterminated"},
        {"project_dir": "s3://b/p", "command": "datasight ask q --project-dir s3://other"},
        {"project_dir": "s3://b/p", "command": "datasight ask q --project-dir=s3://other"},
        {"project_dir": "s3://b/p", "command": "datasight ask q --provenance-file x.json"},
        {"project_dir": "s3://b/p", "command": "datasight ask q --provenance-file=x.json"},
    ],
)
def test_rejected_events_run_nothing(handler_module, monkeypatch, event):
    module, fake_s3 = handler_module
    monkeypatch.setattr(module.subprocess, "run", lambda *a, **k: pytest.fail("ran a command"))
    response = module.handler(event, _context())
    assert response["exit_code"] == 2
    assert response["stderr"]
    assert fake_s3.puts == []


def test_runs_command_and_writes_provenance(handler_module, monkeypatch):
    module, fake_s3 = handler_module
    seen = {}

    def fake_run(args, env, cwd, capture_output, text, timeout):
        seen["args"] = args
        seen["env"] = env
        Path(env["DATASIGHT_PROVENANCE_FILE"]).write_text(
            json.dumps({"question": "Top fuel?", "answer": "Coal", "tools": []}),
            encoding="utf-8",
        )
        return subprocess.CompletedProcess(args, 0, stdout="Coal\n", stderr="note\n")

    monkeypatch.setattr(module.subprocess, "run", fake_run)
    event = {
        "project_dir": "s3://bucket/projects/eia/",
        "command": 'datasight ask "Top fuel?" --format text',
        "user": "jdoe",
    }
    response = module.handler(event, _context())

    assert response == {
        "exit_code": 0,
        "stdout": "Coal\n",
        "stderr": "note\n",
        "invocation_id": "req-1",
    }
    assert seen["args"] == ["datasight", "ask", "Top fuel?", "--format", "text"]
    assert seen["env"]["DATASIGHT_PROJECT_DIR"] == "s3://bucket/projects/eia"

    [put] = fake_s3.puts
    assert put["Bucket"] == "bucket"
    assert put["Key"].startswith("projects/eia/.datasight/provenance/")
    assert put["Key"].endswith("/req-1.json")
    record = json.loads(put["Body"])
    assert record["user"] == "jdoe"
    assert record["exit_code"] == 0
    assert record["datasight"]["answer"] == "Coal"


def test_timeout_still_writes_provenance(handler_module, monkeypatch):
    module, fake_s3 = handler_module

    def fake_run(args, **kwargs):
        raise subprocess.TimeoutExpired(
            args, kwargs["timeout"], output=b"partial answer\n", stderr=b"Using model\n"
        )

    monkeypatch.setattr(module.subprocess, "run", fake_run)
    event = {"project_dir": "s3://bucket", "command": "datasight ask q"}
    response = module.handler(event, _context())

    assert response["exit_code"] == 124
    assert response["stdout"] == "partial answer\n"
    assert response["stderr"].startswith("Using model\ntimed out after")
    [put] = fake_s3.puts
    assert put["Key"].startswith(".datasight/provenance/")
    assert json.loads(put["Body"])["datasight"] is None
