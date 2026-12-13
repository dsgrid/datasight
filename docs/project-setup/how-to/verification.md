# Verify queries across models

datasight generates SQL from natural language, which means the same question
could produce different queries depending on the model, provider, or even
the run. The `datasight verify` command helps you validate that your example
queries produce correct results regardless of which LLM is used.

## The verification workflow

```mermaid
flowchart LR
    A[queries.yaml<br>+ expected] --> B[datasight verify]
    B --> C[Ambiguity<br>analysis]
    B --> D[SQL generation<br>+ result checks]
    C --> E[Warnings:<br>ambiguous questions]
    D --> F[Pass/fail<br>report]

    style A fill:#8a7d55,stroke:#6b6040,color:#fff
    style B fill:#15a8a8,stroke:#023d60,color:#fff
    style C fill:#fe5d26,stroke:#c44a1e,color:#fff
    style D fill:#fe5d26,stroke:#c44a1e,color:#fff
    style E fill:#2e7ebb,stroke:#1a5c8a,color:#fff
    style F fill:#2e7ebb,stroke:#1a5c8a,color:#fff
```

`datasight verify` runs in two phases:

1. **Ambiguity analysis** -- checks each question for structural ambiguities
   that could produce different SQL (temporal granularity, missing counts, etc.)
2. **SQL verification** -- sends each question through the LLM, executes the
   generated SQL, and compares results against the reference SQL or explicit
   expected values

## Add expected results to queries.yaml

Add an `expected` block to any entry in `queries.yaml` to define what
correct output looks like:

```yaml
- question: What are the top 5 states by solar generation?
  sql: |
    SELECT p.state, SUM(g.net_generation_mwh) AS solar_mwh
    FROM generation_fuel g
    JOIN plants p USING (plant_id_eia)
    WHERE g.energy_source_code = 'SUN'
    GROUP BY p.state
    ORDER BY solar_mwh DESC
    LIMIT 5
  expected:
    row_count: 5
    columns: [state, solar_mwh]
    contains: ["CA", "TX"]
```

### Available checks

| Field | Description |
|-------|-------------|
| `row_count` | Exact number of rows expected |
| `min_row_count` | Minimum number of rows |
| `max_row_count` | Maximum number of rows |
| `columns` | Exact column names in order |
| `contains` | Values that must appear somewhere in the results |
| `not_contains` | Values that must NOT appear in the results |

When no `expected` block is present, `datasight verify` compares the
result of the generated SQL with the result of the reference SQL, value by
value. It ignores how the result is presented:

- **Column names and order.** Each reference column must match a generated
  column with the same values; the generated result may have extra columns.
- **Row order.** Rows are compared as a multiset, so missing or duplicated
  rows fail.
- **Units and rounding.** A numeric column may use other units for the whole
  column (MWh as TWh, a fraction as a percent) and be rounded, keeping at
  least two significant digits.
- **Relabeled categories.** A text column may rename values one to one, such
  as fuel codes to names (`COL` → `Coal`).

A query with the right shape but different values fails, and the check
shows the first row that differs. When a match needed units, rounding or
relabeling, the check says so, for example `10 rows x 3 columns match
(total_mwh: scaled x1e-06, rounded to 1 decimal)`.

## Run verification

```bash
datasight verify
```

This runs all queries in `queries.yaml` against the configured model and
database. Output includes an ambiguity analysis table (if any questions are
flagged) followed by a pass/fail verification table:

```
           Ambiguity Analysis (2 warnings)
┃ # ┃ Question                          ┃ Ambiguities              ┃ Suggested Revision          ┃
│ 4 │ Compare coal vs gas over time     │ - "over time" does not   │ Compare coal vs gas monthly │
│   │                                   │   specify granularity    │ generation from 2020-2024   │

                        Verification Results
┃ # ┃ Question                          ┃ Status ┃ Checks               ┃
│ 1 │ Top 10 plants by generation       │ PASS   │ ✓ row_count: 10      │
│ 4 │ Compare coal vs gas over time     │ FAIL   │ ✗ row_count: ...     │

8/9 passed (1 failed), 2 ambiguous
```

The exit code is 0 if all queries pass, 1 if any fail -- making it suitable
for CI pipelines.

### Options

| Flag | Default | Description |
|------|---------|-------------|
| `--model` | from `.env` | Override the model for this run |
| `--queries` | `queries.yaml` | Path to queries file |
| `--project-dir` | `.` | Project directory |

For debug logging, pass `-v` / `--verbose` at the top level: `datasight --verbose verify`.

### Test across models

Run the same suite against different models to compare reliability:

```bash
datasight verify --model claude-opus-5-5
datasight verify --model claude-haiku-5-5
LLM_PROVIDER=openai datasight verify --model gpt-6-luna
LLM_PROVIDER=ollama datasight verify --model qwen2.5:7b
```

## Writing deterministic queries

The ambiguity analysis will flag common issues, but here are guidelines for
writing questions that produce consistent results across models:

1. **Specify temporal granularity.** "Monthly generation over time" not
   "generation over time."
2. **Include counts.** "Top 10 states" not "top states."
3. **Name the metric.** "Largest plants by total MWh" not "largest plants."
4. **Use explicit date ranges.** "From 2020 to 2024" not "recent years."
5. **Name the grouping column.** "By state" not "by region" when multiple
   geographic columns exist.
