"""AWS Lambda entry point: run one ``datasight ask`` command per invocation.

Event::

    {"project_dir": "s3://bucket/projects/eia",
     "command": "datasight ask \\"Which fuel had the most generation?\\" --format text",
     "user": "jdoe"}

Returns ``{"exit_code", "stdout", "stderr", "invocation_id"}`` and writes one
provenance record to ``<project_dir>/.datasight/provenance/YYYY/MM/DD/<id>.json``.
"""

import json
import os
import posixpath
import shlex
import subprocess
import tempfile
from datetime import datetime, timezone
from urllib.parse import urlparse

import boto3  # ty: ignore[unresolved-import]  # provided by the Lambda base image

s3 = boto3.client("s3")

# Set through the environment by the handler; a command may not override them.
_HANDLER_OPTIONS = ("--project-dir", "--provenance-file")

# Seconds kept back from Lambda's deadline to write provenance after a timeout.
_PROVENANCE_RESERVE_S = 15


def _reject(reason: str) -> dict:
    return {"exit_code": 2, "stdout": "", "stderr": reason + "\n"}


def _text(output: str | bytes | None) -> str:
    """Output captured before a timeout; it may be bytes even with text=True."""
    if isinstance(output, bytes):
        return output.decode("utf-8", errors="replace")
    return output or ""


def handler(event, context):
    project_dir = str(event.get("project_dir", "")).rstrip("/")
    if not project_dir.startswith("s3://") or not urlparse(project_dir).netloc:
        return _reject("project_dir must be an s3:// URI")
    try:
        args = shlex.split(event["command"])
    except (KeyError, TypeError, AttributeError, ValueError) as exc:
        return _reject(f"bad command: {exc}")
    if args[:2] != ["datasight", "ask"]:
        return _reject("only 'datasight ask' commands are allowed")
    for option in _HANDLER_OPTIONS:
        if any(a == option or a.startswith(option + "=") for a in args):
            return _reject(f"{option} is set by the handler and cannot be in the command")

    run_id = context.aws_request_id
    started = datetime.now(timezone.utc)
    with tempfile.TemporaryDirectory() as tmp:
        provenance_file = os.path.join(tmp, "provenance.json")
        env = {
            **os.environ,
            "DATASIGHT_PROJECT_DIR": project_dir,
            "DATASIGHT_PROVENANCE_FILE": provenance_file,
            # The query log duplicates provenance; keep it out of S3.
            "QUERY_LOG_PATH": os.path.join(tmp, "query_log.jsonl"),
        }
        timeout = context.get_remaining_time_in_millis() / 1000 - _PROVENANCE_RESERVE_S
        try:
            proc = subprocess.run(
                args, env=env, cwd=tmp, capture_output=True, text=True, timeout=timeout
            )
            exit_code, stdout, stderr = proc.returncode, proc.stdout, proc.stderr
        except subprocess.TimeoutExpired as exc:
            exit_code = 124
            stdout = _text(exc.stdout)
            stderr = _text(exc.stderr) + f"timed out after {timeout:.0f} s\n"
        datasight_record = None
        if os.path.exists(provenance_file):
            with open(provenance_file, encoding="utf-8") as f:
                datasight_record = json.load(f)

    record = {
        "invocation_id": run_id,
        "user": event.get("user"),
        "project_dir": project_dir,
        "command": event["command"],
        "datasight_version": os.environ.get("DATASIGHT_VERSION"),
        "started_at": started.isoformat(),
        "finished_at": datetime.now(timezone.utc).isoformat(),
        "exit_code": exit_code,
        "stdout": stdout,
        "stderr": stderr,
        "datasight": datasight_record,  # question, SQL, answer, tokens, cost
    }
    url = urlparse(project_dir)
    key = posixpath.join(
        url.path.strip("/"), ".datasight", "provenance", f"{started:%Y/%m/%d}", f"{run_id}.json"
    )
    # No try/except: if provenance cannot be saved, the invocation fails.
    s3.put_object(
        Bucket=url.netloc,
        Key=key,
        Body=json.dumps(record, indent=2).encode(),
        ContentType="application/json",
    )
    return {"exit_code": exit_code, "stdout": stdout, "stderr": stderr, "invocation_id": run_id}
