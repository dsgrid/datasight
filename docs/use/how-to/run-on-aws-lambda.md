# Run datasight on AWS Lambda

datasight publishes a container image that runs `datasight ask` as an AWS
Lambda function. Each invocation answers one question against a project
stored in a private S3 bucket, returns stdout, stderr and the exit code,
and writes one provenance record back to the project. The project is read
in place; nothing is copied.

```mermaid
flowchart LR
    caller[Caller] -->|event JSON| handler[Lambda handler]
    handler --> ask["datasight ask<br/>(fresh subprocess)"]
    ask <-->|LLM calls| llm[LLM provider API]
    data[("S3 project<br/>database.duckdb, schema_description.md, queries.yaml")] -->|read in place| ask
    handler -->|one new object| prov[("S3 .datasight/provenance/")]
    handler -->|stdout, stderr, exit code| caller
```

## The image

Each release publishes `ghcr.io/dsgrid/datasight:<version>` (and
`:latest`). Lambda only runs images from Amazon ECR, so copy the version
you want into your ECR repository and point the function at it:

```bash
crane copy ghcr.io/dsgrid/datasight:0.12.0 \
  123456789012.dkr.ecr.us-west-2.amazonaws.com/datasight:0.12.0
aws lambda update-function-code --function-name datasight \
  --image-uri 123456789012.dkr.ecr.us-west-2.amazonaws.com/datasight:0.12.0
```

`docker pull`, `docker tag` and `docker push` do the same as `crane copy`.
Deploy by version tag rather than `:latest`, so each provenance record's
`datasight_version` matches the code that produced it.

To build the image yourself from a wheel in `dist/`:

```bash
uv build --wheel
docker build -f docker/Dockerfile --build-arg VERSION=0.12.0 -t datasight-lambda .
```

## Function settings

| Setting | Value |
| --- | --- |
| Package type | Image, from your ECR repository |
| Architecture | x86_64 |
| Memory | 3,008 MB to start; tune after measuring |
| Timeout | 300 s (Lambda's limit is 900 s) |
| `LLM_PROVIDER` | `anthropic`, `openai` or `ollama` |
| `ANTHROPIC_API_KEY` / `OPENAI_API_KEY` | API key for the provider |
| `ANTHROPIC_MODEL` / `OPENAI_MODEL` | Optional model override |
| `DB_PATH` | Optional; default `database.duckdb`, relative to the project |

The execution role supplies S3 credentials to both DuckDB and the handler.
AWS settings in a project's `.env` are ignored in hosted mode.
Scope it to the projects prefix:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": "s3:GetObject",
      "Resource": "arn:aws:s3:::our-bucket/projects/*"
    },
    {
      "Effect": "Allow",
      "Action": "s3:ListBucket",
      "Resource": "arn:aws:s3:::our-bucket",
      "Condition": {"StringLike": {"s3:prefix": "projects/*"}}
    },
    {
      "Effect": "Allow",
      "Action": "s3:PutObject",
      "Resource": "arn:aws:s3:::our-bucket/projects/*/.datasight/provenance/*"
    }
  ]
}
```

If the bucket uses SSE-KMS, also allow `kms:Decrypt` and
`kms:GenerateDataKey` on its key.

## Invoke the function

Send an event with the project and the command:

```json
{
  "project_dir": "s3://our-bucket/projects/eia",
  "command": "datasight ask \"Which fuel type had the most net generation in 2024?\" --format text",
  "user": "jdoe"
}
```

| Field | Required | Meaning |
| --- | --- | --- |
| `project_dir` | yes | S3 prefix holding the project files and the `.duckdb` database |
| `command` | yes | Must start with `datasight ask`. Split like a shell would, but never run through one. Must not include `--project-dir` or `--provenance-file`; the handler sets both. |
| `user` | no | Caller identity, copied into the provenance record |

The function returns:

```json
{
  "exit_code": 0,
  "stdout": "Coal had the most net generation in 2024 ...",
  "stderr": "Using anthropic model: claude-haiku-5-5\n",
  "invocation_id": "8f0c2b9e-..."
}
```

A rejected event returns `exit_code` 2 with the reason in `stderr` and runs
nothing. A command still running 15 seconds before the function's timeout
is stopped and returns `exit_code` 124.

## Provenance

Each invocation that runs a command writes one new object:

```
s3://our-bucket/projects/eia/.datasight/provenance/YYYY/MM/DD/<invocation_id>.json
```

It holds the caller's `user`, the command, timing, exit code, stdout and
stderr, and under `datasight` the question, answer, model, every SQL
statement with its validation and execution status, and token usage.
`datasight` is `null` when the command failed before the agent ran. Each
invocation writes its own object, so concurrent users never collide. If the
record cannot be written, the invocation fails instead of returning an
answer.

## Test locally

The AWS base image includes the Lambda Runtime Interface Emulator:

```bash
docker run --rm -p 9000:8080 \
  -e LLM_PROVIDER -e ANTHROPIC_API_KEY \
  -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY -e AWS_SESSION_TOKEN -e AWS_REGION \
  datasight-lambda
curl -d @event.json http://localhost:9000/2015-03-31/functions/function/invocations
```

## Limitations

- Only `datasight ask`, one question per invocation. Batch files and
  options that write local files (`--output`, `--sql-script`,
  `--chart-format`) are not useful here; only text is returned.
- Only DuckDB databases.
- `datasight log` is not supported; provenance records replace the query
  log.
- Each invocation stands alone; there is no conversation history.
