# Connect your systems to RowHawk

Every call needs your control plane's address and the **admin token**. Keep the token in your cloud's secrets store.

## Start a run

```
POST https://YOUR-CONTROL-PLANE/v1/runs
Authorization: Bearer ADMIN_TOKEN
Content-Type: application/json

{"pipelines": ["sales"]}
```

The answer is `{"run_id": "..."}`. Read the result with `GET /v1/runs/RUN_ID`. `status` is RUNNING, OK or FAILED.

| From | How |
|---|---|
| AWS EventBridge | Make a connection with an API key named `Authorization` and the value `Bearer ADMIN_TOKEN`, an API destination with the address above, and a rule or a schedule that sends to it |
| AWS Lambda | `rowhawk_client.py` in this folder |
| Google Cloud Scheduler | `gcloud scheduler jobs create http rowhawk --schedule="17 1 * * *" --uri=https://YOUR-CONTROL-PLANE/v1/runs --http-method=POST --headers="Content-Type=application/json,Authorization=Bearer ADMIN_TOKEN" --message-body="{}"`. People who can view the job can see the token, so limit who can |
| Azure Logic Apps | An HTTP action with the address, headers and body above. Read the token from Key Vault |
| Airflow | `../airflow/rowhawk_dag.py` |

## Hear when a run finishes

RowHawk sends this to your address:

```
X-RowHawk-Event: run.finished
X-RowHawk-Signature: t=1798174414,v1=HEX

{"event": "run.finished", "run_id": "...", "status": "OK", "pipelines": [{"pipeline_id": "sales", "connection": "lake", "status": "OK", "rows": 4, ...}]}
```

`HEX` is HMAC-SHA256 of `TIME + "." + the exact body`, with your webhook secret. Refuse messages with a wrong signature or a time more than five minutes old. `rowhawk_client.py` shows how.
