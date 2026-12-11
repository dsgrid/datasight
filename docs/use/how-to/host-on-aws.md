# Host datasight for many users on AWS

datasight can run as one long-lived web server that many people use at once.
In this hosted mode:

- an authenticating layer in front of datasight (a load balancer with an
  identity provider, or a proxy) signs users in and tells datasight who each
  request is from;
- every user has their own conversations, bookmarks, reports and dashboard,
  and can browse and copy other users' content;
- projects come from a fixed catalog; users cannot open other directories,
  add files, or change the LLM connection;
- LLM turns are limited per user and across users.

```mermaid
flowchart LR
    browser[Browser] --> alb["Load balancer<br/>(authenticates users)"]
    alb -->|X-Datasight-User| server["datasight container<br/>(ECS on EC2)"]
    server <-->|LLM calls| llm[LLM provider API]
    server <--> ebs[("EBS volume<br/>project directories")]
```

## The image

Each release publishes `ghcr.io/dsgrid/datasight:<version>` (and `:latest`).
It runs `datasight run` on port 8084 with `DATASIGHT_HOSTED=1`, and has the
DuckDB `httpfs`, `aws` and `spatial` extensions installed. Copy the version
you want into your ECR repository:

```bash
crane copy ghcr.io/dsgrid/datasight:0.12.0 \
  123456789012.dkr.ecr.us-west-2.amazonaws.com/datasight:0.12.0
```

To build it yourself from a wheel in `dist/`:

```bash
bash scripts/build-frontend.sh
uv build --wheel
docker build -f docker/Dockerfile --build-arg VERSION=0.12.0 -t datasight .
```

## Identity

In hosted mode every `/api/` request must carry the user's name in the
`X-Datasight-User` header (set `DATASIGHT_USER_HEADER` to use another). A
request without a valid name gets 401. datasight trusts this header
completely, so:

!!! warning
    The layer in front of datasight must set the header itself and drop any
    copy sent by the browser, and nothing else may reach the container's
    port. Otherwise anyone can act as any user.

`GET /healthz` needs no user; point the load balancer's health check at it.

## Projects

Put each project directory on the EBS volume and list them in
`DATASIGHT_PROJECTS`, separated by `:`. Each project's `.env` supplies its
LLM and database settings as usual; it overrides the container's
environment for that project only. AWS settings are the exception: a
database on S3 is read with the task role's credentials, and AWS variables
in a project's `.env` are ignored.

User content lives in `.datasight/datasight.db` (SQLite) inside each
project, so the volume must be writable by the container's user (UID 1000).
A project that still has the JSON files from older versions must be
converted first; name the user who should own the existing content:

```bash
datasight migrate --project-dir /data/projects/eia --owner alice --dry-run
datasight migrate --project-dir /data/projects/eia --owner alice
```

The JSON files are moved to `.datasight/legacy-json/`.

Users can run any SQL. In hosted mode a DuckDB connection can read only its
database file and the directories in `DATASIGHT_DUCKDB_ALLOWED_DIRS`
(separated by `:`), including everything beneath them. Add the directories
of any files the database's views read, but only directories that hold
nothing but data:

!!! warning
    Never allow a project directory itself, or any directory above one. SQL
    could then read the project's `.env` (API keys) and `.datasight/`
    (every user's content). Keep view data in a subdirectory such as
    `data/` and allow that.

A SQLite project cannot `ATTACH` other databases. For PostgreSQL, Spark
and Flight SQL projects, the database server decides what SQL can reach:
connect with a role that can only read the project's data.

## Settings

| Variable | Default | Meaning |
|---|---|---|
| `DATASIGHT_HOSTED` | `1` in the image | Turn on hosted mode. |
| `DATASIGHT_PROJECTS` | | Project directories users may open. |
| `DATASIGHT_USER_HEADER` | `X-Datasight-User` | Header that names the user. |
| `DATASIGHT_DUCKDB_ALLOWED_DIRS` | | Directories DuckDB SQL may read besides the database file. |
| `DATASIGHT_MAX_CONCURRENT_TURNS` | `4` | LLM turns running at once; more wait in line. |
| `DATASIGHT_TURNS_PER_MINUTE` | `10` | Turns one user may start per minute. |
| `DATASIGHT_MAX_COST_USD_PER_USER_PER_DAY` | no limit | Estimated LLM cost per user per UTC day, from the query log. |
| `DUCKDB_THREADS`, `DUCKDB_MEMORY_LIMIT` | DuckDB's | DuckDB limits, shared by all queries. |

Each user can run one turn at a time. Limits are kept in memory by the one
server process, so run one task, not several.

## Running on ECS

- Use the EC2 launch type, with the EBS volume attached to the instance and
  mounted into the task. Run one task.
- Set the load balancer's idle timeout above your longest answer (for
  example 600 seconds); answers stream as server-sent events, and a turn can
  wait in line before it starts.
- Set the container's `stopTimeout` to 120 seconds so a deployment lets
  running answers finish.
- Back up the volume with EBS snapshots on a schedule (Data Lifecycle
  Manager). `.datasight/datasight.db` uses SQLite's write-ahead log, so a
  snapshot holds a consistent database.
- Send the container's logs to CloudWatch with the `awslogs` driver. Each
  project's `.datasight/datasight.db` records every query and its cost,
  tagged with the user.
- Restart the task to pick up changes to a project's files or `.env`.
