# RowHawk

**Fifty copied jobs mean fifty places to fix one bug. With RowHawk, a new data pipeline is a new row in a table, not a new job.**

One engine reads a control table: what to read, how to join it, where to write it. It runs ETL on Spark and ELT inside your warehouse, on the cloud you already use.

```
pip install "rowhawk[duckdb]"
rowhawk demo
```

Website and guide: https://chetan864.github.io/rowhawk/

Video (1 minute): https://youtu.be/QqxekiU8xTg

## How to use it: Kiran's first pipeline

Kiran's team copies a Glue job every time someone needs a new table. Today he adds a row instead.

1. **See it work.** `rowhawk demo` runs three pipelines on made-up data.
2. **Get the files.** `rowhawk init my-pipelines`, then `cd my-pipelines`. `pipelines.csv` is the control table. `worker.toml` holds the settings.
3. **Add a row** to `pipelines.csv`, then run `rowhawk check pipelines.csv`. If something is wrong, it names the pipeline and the column.
4. **Read the SQL first.** `rowhawk sql pipelines.csv --dialect snowflake`
5. **Run it.** `rowhawk run pipelines.csv --load-raw raw`. Run it twice: nothing is repeated.

## Two planes, kept apart

```
 CONTROL PLANE                              DATA PLANE (inside your cloud, one for each cloud)
 what should run, who changed it,           holds the passwords, reads and writes the data
 how it went, what it cost
                      <---- asks for work ----
 pipelines, history,  ----- one row --------->   Spark: Glue, EMR, Dataproc, Databricks
 runs, budgets        <---- status, counts ---   SQL: Snowflake, BigQuery, Redshift, Postgres
```

- The control plane never connects to the data plane, and never sees rows or passwords. The data plane calls out; no door is opened into your network.
- The data plane sends back a status, a row count, the time taken, an estimated cost, the newest timestamp, a short message, and the [trace](#when-something-goes-wrong-the-trace): the SQL it ran, with the time of each step. If an add-on such as RowHawk Pro asks for it, the names and types of the source columns too, but never a value. The full database error stays in its own log, because errors often quote data.
- The data plane has the last word. It checks each row again, and its settings say which tables it may read and write.
- If the control plane can't be reached just before a load, nothing is loaded.

```
# control plane
export ROWHAWK_ADMIN_TOKEN=$(rowhawk token) ROWHAWK_WORKER_TOKEN=$(rowhawk token)
rowhawk serve

# data plane: set ROWHAWK_TOKEN to the worker token
rowhawk worker --config worker.toml

# you, or your scheduler: set ROWHAWK_TOKEN to the admin token
rowhawk push pipelines.csv
rowhawk trigger --wait
```

## The control table

| Column | What to write | Example |
|---|---|---|
| pipeline_id | a simple name | `sales` |
| mode | `ETL` (Spark) or `ELT` (warehouse) | `ELT` |
| connection | a name from the data plane's settings | `snow` |
| sources | alias=schema.table; the first one drives the join | `o=raw.orders; c=raw.customers` |
| join_condition | alias and match, split by a bar | `c: o.customer_id = c.customer_id` or `left c: ...` |
| filter_condition | optional | `o.quantity > 0` |
| select_columns | expressions, split by `;` | `o.order_id; o.quantity * p.price AS amount` |
| target | schema.table | `mart.sales` |
| load_type | `full`, `append`, `merge` or `merge_latest` | `merge` |
| merge_keys | output columns that identify a row | `order_id` |
| watermark_column | a date or time, to read only new rows | `o.updated_at` |
| lookback_minutes | read this much again, for late rows | `1440` |
| delete_condition | remove these rows from the target | `o.status = 'CANCELLED'` |
| quality_checks | `not_null:col; unique:col; min_rows:n` | `unique:order_id` |
| run_order | lower numbers run first | `1` |
| active | `Y` or `N` | `Y` |

### Safe to run again

A run that is repeated, or that broke in the middle, doesn't repeat rows. `merge`, `merge_latest` and `full` give the same table each time. An `append` saves its start point in the same step as its rows, in a small table named `rowhawk_mark_...` next to the target (on Spark, in the table's own files). So it knows what it has loaded, even if the worker stopped before it could report, or if you start with a new control plane. Empty the target, and it starts again from the control plane's last point.

Starting a run is safe to repeat too, if your scheduler sends a key: `rowhawk trigger --key 2026-12-25`, or `{"key": "2026-12-25"}` with `POST /v1/runs`. The same key gives the same run back for 30 days.

### Bronze, silver and gold

If your team uses the medallion design, name the schemas after the layers. RowHawk does the rest with what it has: `run_order` puts the layers in order, quality checks stop bad rows between them, and labels follow the data from one layer to the next.

```
rowhawk init my-project --medallion
cd my-project
rowhawk run pipelines.csv --load-raw raw
```

The raw tables are the bronze layer: the data as it arrived. Silver holds clean rows without duplicates, and gold holds the totals that people use. `rowhawk check` gives a tip if a pipeline skips a layer or goes back one. It is only a tip: for a few small tables, two layers are enough.

### Full or incremental?

RowHawk does both. You choose for each pipeline, in `load_type`.

| load_type | What it reads | Use it for |
|---|---|---|
| `merge` | New and changed rows. Updates old ones, adds new ones | Most tables: orders, customers, payments. **Start with this one** |
| `merge_latest` | Like `merge`, but it first removes duplicates | Sources that send every change as a new row: CDC feeds, Kafka dumps, daily files |
| `append` | Only new rows | Logs, clicks and events that never change |
| `full` | Everything, and replaces the target | Small lists, and totals such as sales by city |

**Duplicates.** With `merge`, a key that appears twice in the new rows stops the load, and the target stays as it was, because it usually means that something is wrong. `merge_latest` keeps the newest row of each key by `watermark_column`, and exact copies become one row. Two different rows with the same key and the same time still stop the load, because either could be the right one. `append` doesn't look for duplicates in the source.

For `merge`, fill in `merge_keys` and `watermark_column`. If rows can arrive late, add `lookback_minutes`. To repair old data, run once with `--reload`; that works for every type except `append`, which would add the rows twice. A row that is deleted in the source is not noticed: mark it there and use `delete_condition`, or use `full`. `rowhawk check` tells you which pipelines read everything.

Functions you can use: SUM, COUNT, AVG, MIN, MAX, COALESCE, UPPER, LOWER, TRIM, ROUND, ABS, CAST, CASE, CONCAT and MASK. Text goes in single quotes. Rows hold pieces of SQL, so anything that is not on this list, such as a second statement, a subquery, a window function or a comment, is refused.

## Where it runs, and what has been tested

| | Service | Tested |
|---|---|---|
| ELT | DuckDB, Postgres | Yes, on the real thing |
| ELT | Snowflake | With Snowflake's own connector and a local stand-in. Not on a Snowflake account yet |
| ELT | Redshift | Its SQL runs on Postgres. Not on a Redshift cluster yet |
| ELT | BigQuery | With Google's own library and a local stand-in. Not on a Google account yet |
| ETL | Spark on one computer | Yes, Spark 3.5 and 4.0 |
| ETL | AWS Glue 5.1 | The job script runs locally against a stand-in for S3. Not on AWS yet |
| ETL | EMR, Dataproc, Databricks, Azure Synapse | Same Spark engine, starter files in `deploy/`. Not run there yet |

One row works inside one connection. To join Snowflake data with BigQuery data, bring both into one place first.

## Your keys and passwords

**Encryption with your own key.** Add `kms_key` to a connection in the data plane's settings:

| Where | What RowHawk does |
|---|---|
| BigQuery | Every table it makes uses your Cloud KMS key, and so do its working tables and the answers it reads |
| Spark on Amazon S3, also Glue and EMR | Every file is written with SSE-KMS and your key |
| Spark on Google Cloud Storage | Set the key as the bucket's default key. RowHawk checks that the new files have it |
| Snowflake, Redshift, Postgres, Azure storage | These take your key for the whole account, cluster, server or storage account. Set it there |

RowHawk looks at the result, and stops the load if the key isn't on it. It needs only the key's name. Glue's own temporary files need a Glue security configuration, and the control plane's file belongs on a disk that is encrypted with your key.

When AWS KMS or Cloud KMS rotates a key, its name stays the same, so nothing changes here. New data uses the new version, and old data stays readable for as long as you keep the old one.

**Passwords.** Settings name a place, never the password:

    password = "env:DB_PASSWORD"                              # an environment variable
    password = "file:/run/secrets/db_password"                # kept up to date by Vault Agent, Kubernetes or your cloud
    password = "vault:secret/data/warehouse#password"         # HashiCorp Vault itself: set VAULT_ADDR and VAULT_TOKEN_FILE

Files and Vault are read again for each pipeline, so a new password works from the next pipeline on, without a restart. Vault's short-lived logins (`vault:database/creds/etl#username` and `#password`) work too; give them a life longer than your longest pipeline.

**RowHawk's own tokens.** To change one without stopping work, start the control plane with the new value in `ROWHAWK_WORKER_TOKEN` and the old one in `ROWHAWK_WORKER_TOKEN_OLD`. Move your data planes to the new one, then take the old one out. `ADMIN` and `AGENT` work the same way.

## When something goes wrong: the trace

`rowhawk trace` shows the last run, query by query. Add a run id to see an older one, and `-p sales` for one pipeline.

    sales: FAILED, 0 rows, 2.1 s. Quality check failed, target not changed: min_rows:1
      read   raw.orders, updated_at from 2026-12-24 02:00:11
      read   raw.customers
      target mart.sales
      1. read, 1.204 s, OK, snowflake id 01b2c3d4-0000-...
           CREATE OR REPLACE TEMPORARY TABLE ...

You see the exact SQL, the time of each step, which step failed, and the warehouse's own id for the query, so you can open it in the Snowflake or BigQuery console. On Spark you get the application id. The same is at `GET /v1/runs/{id}/trace`. The control plane keeps the last 100 traces of each pipeline.

A trace holds no rows and no error text, because an error can quote your data. The full message is in the data plane's own log. To send no traces, write `trace = false` at the top of the data plane's settings.

### Let PipeHawk explain it

[PipeHawk](https://chetan864.github.io/pipehawk/) is our free tool that explains failed jobs in plain English. Install it next to your data plane with `pip install pipehawk` (0.8 or newer). Make a token with `rowhawk token`, set it as `HAWK_API_TOKEN` and start `pipehawk api`. Set the same token as `PIPEHAWK_TOKEN` where the data plane runs, and add this to its settings:

    [pipehawk]
    url = "http://127.0.0.1:8702"
    token = "env:PIPEHAWK_TOKEN"

When a pipeline fails, the data plane asks PipeHawk what the error means. The cause and what to do then appear in `rowhawk runs`, in the trace, in the Slack alert, in the webhook, and on the Pro dashboard. The error text goes only to your PipeHawk. The control plane gets a general answer that holds no value from the error. No AI is involved. If PipeHawk is off or slow, the run ends just as before, without the explanation.

## Data governance

RowHawk already knows where every column comes from. Add a `catalog.csv` that says who owns each table and how sensitive each column is, and it can follow sensitive data from table to table.

| connection | table | column | class | owner | purpose |
|---|---|---|---|---|---|
| warehouse | raw.customers | customer_name | confidential | | Personal name |
| warehouse | mart.sales | | internal | Finance team | Daily sales report |

The classes are public, internal, confidential and restricted. A row with no column labels the whole table.

```
rowhawk govern import data-map.csv --connection warehouse   # labels from a PrivacyHawk scan
rowhawk govern check pipelines.csv catalog.csv              # what needs attention
rowhawk govern report pipelines.csv catalog.csv             # one page for an auditor
rowhawk govern push catalog.csv                             # the control plane now enforces it
```

- **It stops leaks before they run**, on the control plane and in `rowhawk run`, which uses the `catalog.csv` next to the control table. If a confidential column would reach a table labelled internal, the pipeline can't be saved. If the label came later, the pipeline is stopped at its next run. Other pipelines carry on.
- **The label follows the data**, even through tables that nobody labelled.
- **Mask in the row.** `MASK(c.customer_name)` writes `****`. `MASK(c.card, 4)` keeps the last 4 characters of values with 8 or more.
- **It keeps the history.** Every version of the control table and the catalog is kept, with the name that was given and the time.

What it doesn't do: it sees only the pipelines in the control table, not other jobs or manual queries. It doesn't control who can read a table; your warehouse's own permissions do that. Masking hides a value but isn't always enough to make a person unidentifiable. Changes are recorded under the name that the caller gives, and everyone with the admin token has the same rights. It is a working record, not proof of compliance.

## Connect it to your cloud, both ways

```
 YOUR SYSTEMS  --- start a run, change a row, read results --->  RowHawk's API
 YOUR SYSTEMS  <-- "run finished" (signed message) ------------  RowHawk's control plane
 YOUR CLOUD'S API  <-- start the job ----  RowHawk's launcher (runs in your cloud, with your sign-in)
```

**Your systems call RowHawk.** Anything that can send an HTTPS request can use the API: AWS EventBridge or Lambda, Google Cloud Scheduler, Azure Logic Apps, Airflow. Examples are in `deploy/connect/`. `/openapi.json` on your control plane describes every call, so you can generate a client in your own language.

**RowHawk calls your cloud.** `rowhawk launcher` looks for waiting work and starts your job through your cloud's API, so no machine runs idle. It is part of the data plane: it runs in your cloud with your own sign-in, and the control plane never gets a cloud key.

| Your cloud | `type` in worker.toml | Extra package | Tested |
|---|---|---|---|
| AWS | `aws-glue` | `boto3` | With Amazon's library and a stand-in for AWS |
| Google Cloud | `gcp-dataproc` | `google-cloud-dataproc` | The request is checked with Google's library. Not sent to Google yet |
| Databricks (AWS, Azure, Google) | `databricks` | none | Against a local stand-in |
| Azure | `azure-data-factory` | `azure-identity azure-mgmt-datafactory` | The request is checked with Microsoft's library. Not sent to Azure yet |
| Anything else | `http` | none | Yes |

```
rowhawk launcher --config worker.toml           # keeps looking
rowhawk launcher --config worker.toml --once    # looks once: for a schedule
```

It starts one job for each run and connection. It starts nothing for work that waits on an earlier step or is over budget.

**RowHawk tells your systems.** Set `ROWHAWK_WEBHOOK_URL` and `ROWHAWK_WEBHOOK_SECRET` before `rowhawk serve`. Each finished run is sent as a signed message with names, counts and results, never rows. Check the signature, and ignore a `run_id` you have already seen, because a message can arrive twice.

## Slack

Type `/rowhawk run sales` in Slack, and get a message when a run ends.

1. Make a Slack app. Add a slash command named `/rowhawk` with the address `https://YOUR-CONTROL-PLANE/v1/slack`, and turn on incoming webhooks.
2. Before `rowhawk serve`, set `ROWHAWK_SLACK_SIGNING_SECRET`, `ROWHAWK_SLACK_USERS` (the member IDs that may use it, such as `U012AB3CD,U045EF6GH`) and `ROWHAWK_SLACK_ALERT_URL` (the incoming webhook). For failures only, add `ROWHAWK_SLACK_ALERT_ONLY_FAILURES=yes`.

Commands: `list`, `run NAME`, `runs`, `status RUN_ID`, `costs`. Every request must be signed by Slack. Slack can't change the control table, the catalog or a budget.

## AI agents

`rowhawk mcp` lets an AI assistant answer questions such as "which pipelines failed last night?" over the Model Context Protocol. It uses a third token, `ROWHAWK_AGENT_TOKEN`, with few rights:

- It can look at pipeline names, runs and costs. It can't see SQL, the catalog, or change anything.
- It can start named pipelines only if you set `ROWHAWK_AGENT_MAY_RUN=yes`, and at most 20 runs an hour, shared with Slack.
- **Protection from prompt injection:** the agent only gets names, numbers and fixed sentences. Text that a person typed, or that came from a database error, never reaches the AI model.

```
{"mcpServers": {"rowhawk": {"command": "rowhawk", "args": ["mcp"], "env": {"ROWHAWK_URL": "https://YOUR-CONTROL-PLANE", "ROWHAWK_TOKEN": "THE AGENT TOKEN"}}}}
```

RowHawk itself doesn't call any AI model. What the assistant reads goes to the assistant's own provider.

## Keep the cost down

Cloud services cost money. Before the first run, look up your provider's price for the service you use, put it in `worker.toml` as `price_per_hour`, and set a budget alert with the provider.

```
rowhawk budget lake 5 --action block     # no new pipeline starts on "lake" after an estimated 5 this month
rowhawk costs
```

RowHawk's cost is an estimate: the time each pipeline took x your price. It leaves out start-up time, minimum charges, storage and services that charge by data read, such as BigQuery on demand. A pipeline that is already running is not stopped. Your cloud bill is what counts, so set the provider's own alert too. `deploy/glue/template.yaml` makes an AWS budget alert before it makes anything else.

## Why not just use dbt?

dbt is great for SQL inside the warehouse. RowHawk also covers Spark jobs outside it, and adding a pipeline needs no code. If all your work is SQL in one warehouse and your team likes writing models, use dbt. They also work side by side: RowHawk can load the tables that dbt builds on.

## Limits to know

- **Use it for the common work**: copy, join, filter, total and load. Write a normal job for complex logic, or the table becomes harder to read than code.
- With `table_format = "parquet"`, each run rewrites the whole target and keeps old versions, so set a cleanup rule. Use `"iceberg"` for big tables.
- **ETL and ELT can differ in small ways**, because the engines do. `CAST` to INT rounds in a warehouse and cuts off in Spark, a decimal number turned into text looks different (`1.0E7` or `10000000`), and `UPPER` treats letters such as ß differently. Compare the results if you move a pipeline from one to the other.
- A row dated more than a day in the future is reported. A merge still loads it and keeps reading from yesterday. An append stops until you fix the date.
- If a table once received sensitive data, label the table itself. RowHawk follows the current rows, not old versions.
- Late rows older than `lookback_minutes` are missed. `--reload` reads everything again.
- Rows with an empty watermark are not read. An append can miss a late row with the same timestamp as the last run, and can repeat rows if the machine stops between the load and the report. Prefer merge.
- If a target already exists and you add a column to `select_columns`, add the column to the target first.
- The control plane is one process with one SQLite file. Back that file up.
- RowHawk sends nothing to an AI model, unless you connect an assistant with `rowhawk mcp`.

## For your scheduler and your cloud

`deploy/` has an AWS Glue setup (CloudFormation), an Airflow DAG, a Step Functions state machine, and starter files for Dataproc and Databricks. The API is described at `/openapi.json` on your control plane.

## Made for your setup

RowHawk can be connected to other databases and systems, and large-data support can be added, on request. RowHawk is for sale: to buy the whole app, email chetan.vs9202@gmail.com. Ideas and problems: open an issue here.

MIT licence.
