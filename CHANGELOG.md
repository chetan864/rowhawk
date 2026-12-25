# Changelog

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
