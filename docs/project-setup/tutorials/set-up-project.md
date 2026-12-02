# Set up your first project

This tutorial walks you through creating a datasight project for your
database — from installing the CLI to launching the web UI on your own
data. Allow about ten minutes. By the end you'll have a project directory
with a working `.env`, a database connection, and AI-generated drafts of
the schema description and example queries.

## Prerequisites

- Python 3.11+
- A database: DuckDB file, SQLite file, PostgreSQL server, or CSV/Parquet/Excel files
- An AI provider: Anthropic API key, OpenAI API key, or Ollama (free, local). Not sure which? See [Choosing an AI provider](../../use/concepts/choosing-an-llm.md).

## Install datasight

```bash
uv tool install datasight
```

Don't have [uv](https://docs.astral.sh/uv/) yet? See
[Install datasight](../../use/how-to/install.md). All database
backends (DuckDB, SQLite, PostgreSQL) and LLM providers (Anthropic,
OpenAI, Ollama) are included.

## Store API keys once (recommended)

If you haven't already, create a user-global config file for your API keys
and tokens. You only do this once per machine:

```bash
datasight config init
```

This writes `~/.config/datasight/.env` (honors `XDG_CONFIG_HOME`). Edit it
and uncomment the credentials you actually use — `ANTHROPIC_API_KEY`,
and/or `OPENAI_API_KEY`. Every datasight project on this
machine will pick up these values automatically, so each project's `.env`
only has to set provider, model, and database. Per-project `.env` values
still override the global file when you need a different key for one
project. See [Configuration reference](../../reference/configuration.md) for
the full precedence rules.

## Create a project

```bash
mkdir my-project && cd my-project
datasight init
```

This creates four template files:

`.env`
: API key and database connection settings.

`schema_description.md`
: Describe your database for the AI.

`queries.yaml`
: Example question/SQL pairs.

`time_series.yaml`
: Declare temporal structure for completeness checks. See [Declare time series](../how-to/declare-time-series.md).

## Configure

Edit `.env` with your database path and LLM settings. The examples below
assume you've already run `datasight config init` and put your API keys in
`~/.config/datasight/.env`. If not, you can also paste the key directly
into the project `.env` — both work. For guidance on picking a provider —
data sensitivity, cost tiers, local vs hosted — see
[Choosing an AI provider](../../use/concepts/choosing-an-llm.md).

**Not sure which option to pick? Start with Option A (Anthropic + DuckDB).**

**Option A — Anthropic (cloud API):**

```bash
# LLM_PROVIDER=anthropic is the default
DB_MODE=duckdb
DB_PATH=./my_database.duckdb
```

**Option B — OpenAI (cloud API):**

```bash
LLM_PROVIDER=openai
OPENAI_MODEL=gpt-6-luna
DB_MODE=duckdb
DB_PATH=./my_database.duckdb
```

**Option C — Ollama (local, no API key):**

First, install and start [Ollama](https://ollama.com/), then pull a model
with tool-calling support:

```bash
ollama pull qwen2.5:7b
```

Then configure `.env`:

```bash
LLM_PROVIDER=ollama
OLLAMA_MODEL=qwen2.5:7b
DB_MODE=duckdb
DB_PATH=./my_database.duckdb
```

`qwen2.5:7b` works well for CLI queries. For the web UI with visualizations,
use `qwen2.5:14b` (`ollama pull qwen2.5:14b`). For the best experience,
use a hosted provider — only use Ollama when cost or data-security
requirements demand local inference.

All three LLM options above assume **DuckDB**, which is the right choice if you don't
already have a database. Stick with `DB_MODE=duckdb` and skip to the next section
unless you have an existing SQLite or PostgreSQL database to point at.

**Using SQLite or PostgreSQL?** Set `DB_MODE` accordingly:

```bash
# SQLite
DB_MODE=sqlite
DB_PATH=./my_database.sqlite

# PostgreSQL
DB_MODE=postgres
POSTGRES_HOST=localhost
POSTGRES_PORT=5432
POSTGRES_DATABASE=mydb
POSTGRES_USER=datasight
POSTGRES_PASSWORD=secret
# Or use a connection string instead:
# POSTGRES_URL=postgresql://user:pass@host:5432/dbname
```

See [Configuration reference](../../reference/configuration.md) for all
PostgreSQL options.

### Auto-generate documentation

Instead of writing `schema_description.md` and `queries.yaml` by hand,
you can let the AI generate them from your database:

```bash
datasight generate
```

You can also pass existing database files or tabular files directly
instead of configuring a database first:

```bash
# Existing DuckDB database: referenced directly
datasight generate generation.duckdb

# Existing SQLite database: referenced directly
datasight generate generation.sqlite

# CSV inputs: datasight creates ./database.duckdb
datasight generate generation.csv plants.csv

# Parquet inputs: datasight creates ./database.duckdb
datasight generate generation.parquet plants.parquet

# Excel inputs: each sheet becomes a table in ./database.duckdb
datasight generate generation.xlsx plants.xlsx

# CSV inputs with a custom output DuckDB path
datasight generate generation.csv plants.csv --db-path db/project.duckdb

# Parquet inputs with a custom output DuckDB path
datasight generate generation.parquet plants.parquet --db-path db/project.duckdb
```

For a single existing DuckDB or SQLite file, datasight creates or updates
`.env` to point at that database directly.

When CSV, Parquet, Excel, or mixed file inputs are passed, datasight also:

- Writes a persistent DuckDB file (`database.duckdb` by default in the
  project directory) with views pointing at each CSV/Parquet input file.
  Excel sheets are materialized as tables (one table per sheet — see
  [Query files directly](../how-to/querying-files.md#excel-files)).
- Creates or updates `.env` with `DB_MODE=duckdb` and `DB_PATH` set to
  the new database. Existing entries are replaced in place; other env
  values (like `ANTHROPIC_API_KEY`) are preserved.

Use `--db-path <path>` to write that generated DuckDB somewhere else
(for example, `--db-path db/project.duckdb`). The path may be absolute or
relative to `--project-dir`. Do not use `--db-path` with a single existing
DuckDB or SQLite database; those inputs are referenced directly.

The command connects to your database (or creates an ephemeral one from
the given files), inspects tables and columns, samples code/enum columns
to identify their meanings, and produces draft versions of
`schema_description.md` and `queries.yaml`. Review and edit the results —
the AI gets you a solid starting point but you know your data best.

It also seeds a `measures.yaml` file for project-specific semantic
overrides and a `time_series.yaml` file for temporal completeness
declarations (see [Declare time series](../how-to/declare-time-series.md)).

To regenerate after making database changes:

```bash
datasight generate --overwrite
```

### Manual editing

You can also write these files by hand, or refine the generated versions.

Edit `schema_description.md` to explain your data — domain concepts, column
meanings, code lookups, and query tips. The AI uses this context to write
better SQL. See [Write a schema description](../how-to/schema-description.md) for guidance.

Edit `queries.yaml` with example questions and their correct SQL. See
[Create example queries](../how-to/example-queries.md) for guidance.

If your project contains energy metrics, rates, or project-specific formulas,
edit `measures.yaml` to lock in semantic behavior such as:

- default aggregation
- weighted-average columns
- display name and numeric format
- preferred chart types
- calculated measures such as `net_load_mw`

See [Configure semantic measures](../how-to/configure-measures.md) for the full `measures.yaml` workflow.

## Run

```bash
datasight run
```

Open <http://localhost:8084> in your browser. The sidebar shows your database
tables, recipes, example queries, and saved artifacts. The landing page also
lets you start with guided built-in workflows (no AI call needed) such as:

- profiling the dataset
- surfacing key dimensions
- finding likely trend charts
- auditing nulls and suspicious ranges

After that first pass, type a question in plain English and the AI will write
SQL, run it, and display the results. Ask for a chart and it will generate an
interactive Plotly visualization.

### Headless mode

You can also ask questions from the command line without starting a web server:

```bash
datasight ask "What are the top 10 records by the largest numeric column?"
datasight ask "Show trends over time" --chart-format html -o chart.html
datasight ask "Top 5 states" --format csv -o results.csv
datasight ask --file questions.txt --output-dir batch-output
datasight profile
datasight quality --table generation_fuel
datasight dimensions --table generation_fuel
datasight trends --table generation_fuel
```

See [Ask questions from the CLI](../../use/how-to/ask-from-cli.md) for batch mode, export
options, and diagnostics.

## What happens at startup

```mermaid
flowchart TB
    A[datasight run] --> B[Load .env: project values override global]
    B --> C[Connect to database]
    C --> D[Introspect schema]
    D --> E[Load schema_description.md]
    E --> F[Load queries.yaml]
    F --> G[Start FastAPI server]

    style A fill:#15a8a8,stroke:#023d60,color:#fff
    style B fill:#8a7d55,stroke:#6b6040,color:#fff
    style C fill:#2e7ebb,stroke:#1a5c8a,color:#fff
    style D fill:#2e7ebb,stroke:#1a5c8a,color:#fff
    style E fill:#8a7d55,stroke:#6b6040,color:#fff
    style F fill:#8a7d55,stroke:#6b6040,color:#fff
    style G fill:#fe5d26,stroke:#023d60,color:#fff
```

datasight auto-discovers your tables, columns, and row counts, then combines
that with your description and example queries to give the AI full context
about your database.
