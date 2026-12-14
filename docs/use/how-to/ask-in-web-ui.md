# Ask questions in the web UI

Once `datasight run` is open in your browser, you can load data, navigate the
schema, and chat with the AI. This guide covers the day-to-day question
workflow. For the full catalog of UI controls, see the
[web UI reference](../../reference/web-ui.md).

![Chat view with schema sidebar and a completed query](../../assets/screenshots/02-chat-view.png)

## Load data

From the landing page you have three entry points:

- **Guided starter** — pick a workflow like *Profile this dataset* or *Audit
  nulls and outliers* before loading data. datasight runs the starter as
  soon as your data loads.
- **Explore Files** — enter a path to a CSV, Parquet, Excel, or DuckDB file
  (or a directory of CSV/Parquet/Excel files) and click **Explore**.
- **Open Project** — click a recent project or enter a project directory
  path. A project directory must contain `schema_description.md`.

If no LLM provider is detected (i.e., you haven't configured an API key),
you'll be prompted to enter one before going further. See
[Install datasight](install.md) for how to get a key.

## Explore the schema

The left sidebar lists your tables. Click a table name to expand it and see
its columns with types.

- **Schema search** — the search box above the table list filters both
  table names and column names. Column hits auto-expand their table and
  highlight the match inline.
- **Preview rows** — click **Preview rows** at the top of an expanded
  table to see its first 10 rows.
- **Column statistics** — click any column name to see distinct count,
  null count, min, max, and average (for numeric columns).

Both previews and stats are cached in the browser and server, so reopening
the same item is usually instant.

## Ask a question

Type your question in the chat input. The AI writes SQL, runs it, and
returns a table, an interactive Plotly chart or a map. After each response it suggests 2–3 follow-up questions as clickable buttons.

If your project has a `queries.yaml` file, example queries appear in the
sidebar. Click one to populate the input. When a table is selected, only
queries relevant to that table are shown.

### Prompt recipes

The **Recipes** sidebar section contains reusable prompts generated from the
loaded schema — profile the biggest tables, break down by a likely
dimension, start with a trend analysis, summarize a likely measure. Click a
recipe to load it into the chat input, then edit or send it.

### Inspect tools

The **Inspect** sidebar section gives direct access to the built-in
inspection tools that power the guided starters: **Profile dataset**,
**Key measures**, **Find dimensions**, **Quality audit**, **Trend ideas**.
These run without calling the AI, so they're fast and have no token cost.
They're useful after a project is already loaded — you can rerun them
without going back to the landing page.

If a table is selected, the section also offers table-scoped actions
(**Profile selected table**, **Dimensions on table**, and so on). The scope
label at the top of the section shows whether the action will run on the
full dataset or the selected table.

## Save an explore session as a project

After exploring files, the header shows an **Explore** indicator and a
**Save** button. Click **Save** to persist the session. Enter a directory
path and optional name. If an LLM is configured, datasight auto-generates
`schema_description.md` and `queries.yaml` in the background and seeds a
`measures.yaml` scaffold from the inferred semantic measures.

## Switch between projects

Click the **datasight** logo or the switch icon in the header to open the
project switcher. You can start a **Quick Explore**, pick a **Recent
project**, or enter a path to open a new project.

When you switch, datasight loads the new project's `.env`, connects to its
database, loads its schema and example queries, and clears the current chat
(previous conversations remain in History).

!!! note "Configuration inheritance"
    **LLM settings** (API keys, model) can come from either the startup
    directory or the project's `.env`. **Database settings** always come
    from the project's `.env`.

## Work with results

### Tables

Result tables support:

- **Sort** — click any column header to sort ascending/descending
- **Filter** — type in the filter input above the table to narrow rows
- **Pagination** — large results are paginated (25 rows per page)
- **CSV export** — click **Download CSV** to download the visible data

### Charts

Charts render as interactive Plotly plots. Use the chart toolbar to switch
chart type (bar, line, scatter, pie), edit the title and axis labels, or
save the Plotly JSON spec. See [Create visualizations](create-visualizations.md)
for prompt patterns.

### Maps

If your data has coordinates or geometry, ask for a map. Hover over a mark to see
its values. See [Create maps](create-maps.md) for layer types and limits.

### Result provenance

Each live result card includes a **Source** disclosure with the originating
question, tool type, row and column counts, execution time, chart type, and
the generated SQL. Pinned dashboard cards preserve this metadata and
exported dashboards include it as well.

### Ask another model

With a second-opinion model configured (**Settings → Second-Opinion Model**, or
`SECOND_OPINION_MODEL` / `SECOND_OPINION_LLM_PROVIDER` in `.env`), an **Ask** button appears
under the latest answer, such as **Ask gpt-4o**. It asks the same question
again with that model, as a new turn below the first answer, labeled
*Second opinion from gpt-4o*.

The second model sees the conversation up to the question, including earlier
clarifications, but not the answer it is a second opinion on, so it works
the answer out on its own. A model from a different provider is less likely
to make the same mistakes.

When the second answer is done, datasight reruns both answers' final queries
and compares the results, ignoring column names, row order, units and
rounding:

- **Same result as the first answer** means both queries returned the same
  data.
- Otherwise, click **What's different?** for the second-opinion model to list
  how the two queries and results differ: filters, time range, grouping,
  units, rows only one has. It doesn't say which answer is right: answers can
  differ because one is wrong, or because the question allows more than one
  reading.

## Troubleshooting

### "Maximum context length exceeded" or "request too large"

Your database schema is too large for the LLM's context window. This
commonly happens with small local models (for example, `qwen2.5:7b` has a
32K-token context) when the database has many tables. Ask your project developer to
[limit the schema sent to the LLM](../../project-setup/how-to/schema-config.md)
via a `schema.yaml` file, or switch to a provider with a larger context
window (OpenAI, Anthropic, or a local Ollama model).
