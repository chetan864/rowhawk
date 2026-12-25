# Changelog

## 0.8.0
New: a link to PipeHawk. When a pipeline fails, your own PipeHawk can explain why and what to do, in `rowhawk runs`, the trace, Slack and the webhook. Optional, and the error text never leaves your side.

## 0.7.0
For add-ons only; RowHawk works the same without any. An add-on can now recognise people with their own keys, check or hold a call before it happens, hear of each change, and answer web addresses of its own, such as for a company sign-in.

New: your own encryption key. Set `kms_key` on a connection in the data plane's settings.
- BigQuery: every table RowHawk makes uses it (CMEK), with the working tables and the answers of its own questions.
- Spark on Amazon S3, also on Glue and EMR: every file is written with it (SSE-KMS). On Google Cloud Storage, set it as the bucket's default key; RowHawk checks that the files have it.
- RowHawk looks at the result. A table or file without the key stops the load with the reason.
- Snowflake, Redshift, Postgres and Azure take your key for the whole account, cluster, server or storage account. RowHawk says so if you set it in the wrong place.

New: passwords from HashiCorp Vault (`vault:PATH#FIELD`) or from a file (`file:/path`). They are read again for each pipeline, so a changed password needs no restart. The old and the new control plane token can work side by side while you change them.

New: `rowhawk trace` shows every query of a run in order, with its time, its result and the warehouse's own id, and what was read and written, from which point in time.

A wrong setting of an add-on now stops the control plane's start, with the reason.

## 0.6.0
New: `load_type` can be `merge_latest`. It keeps the newest row of each key, for sources that send every change as a new row. `rowhawk check` names the pipelines that read their whole source in every run.

- An `append` never adds the same rows twice, even if the worker stops after the load and before its report. The start point is saved together with the rows.
- `key` with "start a run": the same key never starts a second run, so a scheduler can safely try again.
- `rowhawk init --medallion` makes a starter with raw (bronze), silver and gold tables. `rowhawk check` gives a tip when a pipeline skips a layer.

Fixes found by our AI test agent, and by a test with 100 million rows.
- Big loads into DuckDB need less memory. `memory_limit` in the connection's settings sets a limit, such as "4GB".
- The report of source columns can't stop a result from being saved any more. With very wide or unusual sources, an append could load rows twice.
- The values of an ENUM, and the first row of a CSV file without a header, are never sent as column names or types.
- One old row that this version refuses no longer stops the other pipelines. It fails by itself, with the reason.
- A broken add-on can't stop a command, the control plane or a data plane.
- The control plane is faster with many pipelines.

## 0.5.0
- Add-ons can add calls, pages and commands (`rowhawk.plugins`). RowHawk works the same without any.
- If an add-on asks for it, the data plane also reports the column names and types of the sources. Never rows.

## 0.4.1
Important security and data fixes. Please don't use 0.4.0 or older. Found by our AI test agent before release.
- A control row could read tables outside its sources, or settings of the machine. Now only listed expressions are allowed.
- One row with a date far in the future could hide all later rows. A number as the watermark could load rows twice.
- `rowhawk run` now uses `catalog.csv`. A pipeline that is switched off still counts in governance.
- ROUND works on Postgres, SQL words are refused as names, `;` is allowed inside quotes, and common mistakes get a plain message.

## 0.4.0
Slack: commands to see and start pipelines, and a message when a run ends. AI agents: `rowhawk mcp` lets an assistant look at pipelines, runs and costs with its own limited token. It can start a run only if the owner allows it.

## 0.3.0
Data governance: owners and sensitivity labels, column lineage, a stop for sensitive data that goes to a less protected table, MASK() in select_columns, an audit report, and labels from PrivacyHawk's scan.

## 0.2.0
Connect both ways. `rowhawk launcher` starts the customer's own cloud jobs (AWS Glue, Google Dataproc, Databricks, Azure Data Factory, or any HTTPS address) when work is waiting. Signed messages tell other systems when a run finishes. The API description now lists every field.

## 0.1.0
First version: control table, ETL on Spark, ELT on DuckDB, Postgres, Redshift, Snowflake and BigQuery, separate control and data planes, API, run history, budgets, AWS Glue setup.
