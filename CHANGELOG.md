# Changelog

## 0.4.0
Slack: commands to see and start pipelines, and a message when a run ends. AI agents: `rowhawk mcp` lets an assistant look at pipelines, runs and costs with its own limited token. It can start a run only if the owner allows it.

## 0.3.0
Data governance: owners and sensitivity labels, column lineage, a stop for sensitive data that goes to a less protected table, MASK() in select_columns, an audit report, and labels from PrivacyHawk's scan.

## 0.2.0
Connect both ways. `rowhawk launcher` starts the customer's own cloud jobs (AWS Glue, Google Dataproc, Databricks, Azure Data Factory, or any HTTPS address) when work is waiting. Signed messages tell other systems when a run finishes. The API description now lists every field.

## 0.1.0
First version: control table, ETL on Spark, ELT on DuckDB, Postgres, Redshift, Snowflake and BigQuery, separate control and data planes, API, run history, budgets, AWS Glue setup.
