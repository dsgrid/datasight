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
    alb -->|signed user token| server["datasight container<br/>(ECS on EC2)"]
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

In hosted mode every `/api/` request must name its user. A request without a
valid name gets 401.

### Behind a load balancer that authenticates users

Add an `authenticate-oidc` or `authenticate-cognito` action to the load
balancer's HTTPS listener rule, then set `DATASIGHT_ALB_ARN` to the load
balancer's ARN. datasight then reads the user from the
[signed token](https://docs.aws.amazon.com/elasticloadbalancing/latest/application/listener-authenticate-users.html#user-claims-encoding)
the load balancer sends in `x-amzn-oidc-data`. It checks the signature
against AWS's public key for the load balancer's region, checks that the
token was signed by that load balancer and hasn't expired, and refuses it
otherwise. The user's name is the token's `email` claim; set
`DATASIGHT_USER_CLAIM` to use another, such as `sub` (the identity
provider's user id).

!!! warning
    A user's email is their key to their content. Keep `email` only if the
    identity provider verifies addresses and gives each to one account, as a
    corporate directory does. datasight refuses tokens marked
    `email_verified: false`, but not every provider sends that claim.
    Otherwise use `sub`. Request the claim's scope (`email`) in the
authenticate action.

This needs the `hosted` extra (`pip install 'datasight[hosted]'`), which
the image includes. datasight fetches each signing key from
`public-keys.auth.elb.<region>.amazonaws.com` once, so the container needs
outbound HTTPS.

Don't use `x-amzn-oidc-identity` as `DATASIGHT_USER_HEADER`: the load
balancer doesn't sign it, so anyone who reaches the container can forge it.

### Behind another proxy

Without `DATASIGHT_ALB_ARN`, datasight reads the user's name from the
`X-Datasight-User` header (set `DATASIGHT_USER_HEADER` to use another) and
trusts it completely, so:

!!! warning
    The layer in front of datasight must set the header itself and drop any
    copy sent by the browser, and nothing else may reach the container's
    port. Otherwise anyone can act as any user.

With either setup, allow traffic to the container only from the load
balancer: reference the load balancer's security group in the task's.

### Cross-site requests

datasight refuses `/api/` requests that a browser says another site
started (`Sec-Fetch-Site`), or, when the browser doesn't send that header,
whose `Origin` is not the server's own host. The load balancer's session
cookie is sent with cross-site requests, so without this check another site
could act as a signed-in user. Serve the UI and the API from the same origin.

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

Users can run any SQL. In hosted mode a DuckDB connection can reach only its
database (a file, or an `s3://` object) and the directories in
`DATASIGHT_DUCKDB_ALLOWED_DIRS` (separated by `:`), including everything
beneath them. Entries can be local directories or `s3://bucket/prefix/`
prefixes. Add the directories of any files the database's views read, but
only directories that hold nothing but data.

DuckDB can also *write* to the allowed directories (`COPY ... TO`), so any
user could replace the data everyone sees. Mount local data directories
read-only into the container (`"readOnly": true` in the task's
`mountPoints`), and give the task role read-only access to allowed S3
prefixes.

!!! warning
    Never allow a project directory itself, or any directory above one. SQL
    could then read the project's `.env` (API keys) and `.datasight/`
    (every user's content). Keep view data in a subdirectory such as
    `data/` and allow that.

A SQLite project is opened read-only and cannot `ATTACH` other databases. For PostgreSQL, Spark
and Flight SQL projects, the database server decides what SQL can reach:
connect with a role that can only read the project's data.

## Settings

| Variable | Default | Meaning |
|---|---|---|
| `DATASIGHT_HOSTED` | `1` in the image | Turn on hosted mode. |
| `DATASIGHT_PROJECTS` | | Project directories users may open. |
| `DATASIGHT_ALB_ARN` | | ARN of the load balancer whose signed token names the user. |
| `DATASIGHT_USER_CLAIM` | `email` | Token claim that names the user (with `DATASIGHT_ALB_ARN`). |
| `DATASIGHT_USER_HEADER` | `X-Datasight-User` | Header that names the user (without `DATASIGHT_ALB_ARN`). |
| `DATASIGHT_DUCKDB_ALLOWED_DIRS` | | Directories or `s3://` prefixes DuckDB SQL may reach besides the database. |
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
