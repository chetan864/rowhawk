"""Start a RowHawk run from Airflow and wait for it. Airflow only talks to the control plane, never to the data.

Set ROWHAWK_URL and ROWHAWK_TOKEN (the admin token) from your secrets store. Needs: pip install rowhawk
"""
import time

import pendulum
from airflow.decorators import dag, task


@dag(schedule="17 1 * * *", start_date=pendulum.datetime(2026, 1, 1, tz="UTC"), catchup=False, max_active_runs=1)
def rowhawk_daily():
    @task(retries=0)
    def run():
        from rowhawk.client import Client
        c = Client.from_env()
        run_id = c.call("POST", "/v1/runs", {})["run_id"]
        for _ in range(720):
            got = c.call("GET", f"/v1/runs/{run_id}")
            if got["status"] != "RUNNING":
                break
            time.sleep(10)
        bad = [f"{t['pipeline_id']}: {t['message']}" for t in got["tasks"] if t["status"] != "OK"]
        if bad:
            raise RuntimeError("; ".join(bad))
    run()


rowhawk_daily()
