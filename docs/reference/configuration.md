# Configuration reference

datasight is configured via environment variables, loaded from two `.env`
files: a per-project `.env` in the project directory, and an optional
**user-global** `.env` shared across every project. CLI flags override both.

## Global vs project config

Most users want to store API keys and tokens **once**, not in every project.
Run:

```bash
datasight config init
```

…to create `~/.config/datasight/.env` (honors `XDG_CONFIG_HOME`) from a
template. Put credentials such as `ANTHROPIC_API_KEY` and `OPENAI_API_KEY`
there. Then each project's `.env` only needs to set provider,
model, and database — for example:

```bash
# project .env
LLM_PROVIDER=openai
OPENAI_MODEL=gpt-6.1-terra
DB_MODE=duckdb
DB_PATH=./my_database.duckdb
```

Per-project values **override** the global file, so you can still pin a
specific API key or model on a single project when needed.

To inspect which provider, model, and database you'd connect to right now —
and which config files were loaded — run:

```bash
datasight config show
```

## Environment variables

### LLM provider

| Variable | Default | Description |
|----------|---------|-------------|
| `LLM_PROVIDER` | `anthropic` | LLM backend: `anthropic`, `openai`, or `ollama` |

For help picking a provider, see [Choosing an LLM](../use/concepts/choosing-an-llm.md).

### Anthropic settings (when `LLM_PROVIDER=anthropic`)

| Variable | Default | Description |
|----------|---------|-------------|
| `ANTHROPIC_API_KEY` | *(required)* | Anthropic API key |
| `ANTHROPIC_MODEL` | `claude-haiku-5-5` | Model name. Haiku is recommended for most use cases; it handles SQL generation well at a fraction of the cost of larger models. |
| `ANTHROPIC_BASE_URL` | — | Custom API endpoint (e.g. Azure AI Foundry, AWS Bedrock gateway) |

### OpenAI settings (when `LLM_PROVIDER=openai`)

| Variable | Default | Description |
|----------|---------|-------------|
| `OPENAI_API_KEY` | *(required)* | OpenAI API key |
| `OPENAI_MODEL` | `gpt-6-luna` | Model name. `gpt-6-luna` handles most SQL generation well; step up to `gpt-6.1-terra` or `gpt-6.2-sol` for harder schemas. |
| `OPENAI_BASE_URL` | `https://api.openai.com/v1` | Custom API endpoint (e.g. Azure OpenAI, corporate gateway). datasight calls the Responses API (`/responses`), which current OpenAI models need for tool calls, so the endpoint must serve it. |

### Ollama settings (when `LLM_PROVIDER=ollama`)

| Variable | Default | Description |
|----------|---------|-------------|
| `OLLAMA_MODEL` | `qwen2.5:7b` | Ollama model name (must support tool calling). `qwen2.5:7b` is the safest cross-platform default (~2 GB resident, fits on 16 GB Macs). For Apple Silicon with 48 GB+ unified memory, `qwen3.6:35b-a3b-coding-mxfp8` gives richer answers at comparable decode speed. See [Choosing an AI provider](../use/concepts/choosing-an-llm.md#apple-silicon-mlx-native-models). |
| `OLLAMA_BASE_URL` | `http://localhost:11434/v1` | Ollama API endpoint |

### Second-opinion model (optional)

A second model the web UI can ask the latest question again, to compare
answers. See [Ask another model](../use/how-to/ask-in-web-ui.md#ask-another-model).
It uses the API key and base URL configured above for its provider.

| Variable | Default | Description |
|----------|---------|-------------|
| `SECOND_OPINION_LLM_PROVIDER` | primary provider | `anthropic`, `openai` or `ollama` |
| `SECOND_OPINION_MODEL` | that provider's configured model | Model name |

Setting either variable turns the second-opinion model on. You can also set it
under **Settings → Second-Opinion Model** in the web UI.

### Database settings

| Variable | Default | Description |
|----------|---------|-------------|
| `DB_MODE` | `duckdb` | Database type: `duckdb`, `sqlite`, `postgres`, `flightsql`, or `spark` |
| `DB_PATH` | `./database.duckdb` | Path to DuckDB or SQLite file (used when `DB_MODE=duckdb` or `sqlite`) |

#### PostgreSQL settings (when `DB_MODE=postgres`)

| Variable | Default | Description |
|----------|---------|-------------|
| `POSTGRES_URL` | — | Connection string (takes precedence over individual fields). Example: `postgresql://user:pass@host:5432/dbname` |
| `POSTGRES_HOST` | `localhost` | Database host |
| `POSTGRES_PORT` | `5432` | Database port |
| `POSTGRES_DATABASE` | — | Database name |
| `POSTGRES_USER` | — | Username |
| `POSTGRES_PASSWORD` | — | Password |
| `POSTGRES_SSLMODE` | `prefer` | SSL mode: `disable`, `prefer`, `require`, `verify-ca`, `verify-full` |

For production, use `POSTGRES_SSLMODE=verify-full` and consider using a
`.pgpass` file or environment variables rather than storing passwords in `.env`.

#### Flight SQL settings (when `DB_MODE=flightsql`)

| Variable | Default | Description |
|----------|---------|-------------|
| `FLIGHT_SQL_URI` | `grpc://localhost:31337` | Flight SQL server URI |
| `FLIGHT_SQL_TOKEN` | — | Bearer token for Flight SQL auth |
| `FLIGHT_SQL_USERNAME` | — | Username for Flight SQL basic auth |
| `FLIGHT_SQL_PASSWORD` | — | Password for Flight SQL basic auth |

#### Spark Connect settings (when `DB_MODE=spark`)

Requires the `spark` extra: `pip install 'datasight[spark]'`.

| Variable | Default | Description |
|----------|---------|-------------|
| `SPARK_REMOTE` | `sc://localhost:15002` | Spark Connect URI (e.g. `sc://spark.example.com:15002`) |
| `SPARK_TOKEN` | — | Optional bearer token for Spark Connect auth |
| `SPARK_MAX_RESULT_BYTES` | `104857600` | Client-side cap on Arrow result size (100 MiB default). Results above this are truncated to protect the web server on multi-TB backends. |

### Other settings

| Variable | Default | Description |
|----------|---------|-------------|
| `SCHEMA_DESCRIPTION_PATH` | `./schema_description.md` | Schema description file |
| `EXAMPLE_QUERIES_PATH` | `./queries.yaml` | Example queries file |
| `SCHEMA_INCLUDE_MAX_BYTES` | `20000` | Per-URL size cap for `[include:…](url)` directives inside the schema description. Set to `0` to skip include resolution entirely — useful when fetched pages push the prompt past a small-context model's token limit. |
| `SCHEMA_INCLUDE_ALLOW_PRIVATE_HOSTS` | `false` | Opt-in switch that disables the SSRF guard on `[include:…](url)` directives, allowing fetches from `localhost`, private IP ranges, and `.internal`/`.local` hostnames. Leave off unless a project intentionally references an internal documentation server. |
| `PORT` | `8084` | Web UI port |
| `QUERY_LOG_PATH` | unset (log to `.datasight/datasight.db`) | Write the SQL query log to this JSONL file instead of the project database (ignored in hosted mode). Logging is always on for project sessions ([guide](../use/how-to/review-query-log.md)) |
| `CLARIFY_SQL` | `true` | Ask clarifying questions for ambiguous queries ([guide](query-confidence-toggles.md)) |
| `CONFIRM_SQL` | `false` | Require user approval before executing SQL ([guide](query-confidence-toggles.md)) |
| `EXPLAIN_SQL` | `false` | Show plain-English SQL explanations ([guide](query-confidence-toggles.md)) |
| `SHOW_PROVENANCE` | `false` | Show copyable run details in the web UI |
| `STREET_BASEMAP` | `false` | Draw maps on a street map from CARTO, which tells CARTO the area shown ([guide](../use/how-to/create-maps.md#backdrop-and-privacy)) |
| `SQL_CACHE_MAX_BYTES` | `1073741824` (1 GiB) | In-memory SQL result cache budget ([concept](../design/sql-result-cache.md)). Set to `0` to disable. |
| `MAX_COST_USD_PER_TURN` | `1.0` | Per-question LLM spend cap (USD). The agent aborts with a visible stop message when the running estimated cost exceeds this value. Set to `none`, `off`, or `disabled` to turn off the check. |

## Project files

A datasight project directory contains:

| File | Required | Description |
|------|----------|-------------|
| `.env` | Yes | API key and connection settings |
| `schema_description.md` | No | Domain context for the AI ([guide](../project-setup/how-to/schema-description.md)). Always a local file, even when using Flight SQL. |
| `queries.yaml` | No | Example question/SQL pairs ([guide](../project-setup/how-to/example-queries.md)). Always a local file, even when using Flight SQL. |
| `.datasight/` | No | Auto-created directory for app state, including the query log ([guide](../use/how-to/review-query-log.md)) (see below) |

### `.datasight/` directory

datasight stores persistent state in a `.datasight/` directory inside the
project directory. This is created automatically and should be added to
`.gitignore`.

| Path | Description |
|------|-------------|
| `.datasight/datasight.db` | SQLite database of user content, each row tagged with the user who owns it: conversations, bookmarks, reports, dashboards, dashboard templates and the query log. |
| `.datasight/legacy-json/` | JSON files from earlier datasight versions, moved here after `datasight.db` imported them. |
| `.datasight/grounding_snapshot.json` | Schema snapshot written by `datasight tidy apply`. |

Projects from earlier versions kept user content in JSON files under
`.datasight/`. datasight won't open such a project until you import them
with `datasight migrate`, which assigns them to your user name, or to
another name with `--owner`.

## Precedence

Settings are resolved in this order (highest priority first):

1. CLI flags (`--port`, `--db-mode`, `--db-path`, `--model`)
2. Environment variables (shell exports)
3. `.env` file in the project directory
4. User-global `.env` (`~/.config/datasight/.env`)
5. Built-in defaults
