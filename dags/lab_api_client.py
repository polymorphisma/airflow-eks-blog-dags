"""Shot 2: the same question answered through the REST API, as in the blog post."""
from datetime import datetime

import requests
import airflow_client.client as airflow_api
from airflow.sdk import Connection, dag, task

# In-cluster Service, so task traffic does not go through the ALB
API_URL = "http://airflow-api-server.airflow.svc.cluster.local:8080"


@dag(schedule=None, start_date=datetime(2026, 1, 1), catchup=False, tags=["blog-lab"])
def lab_api_client():
    @task(retries=0)
    def count_failed_runs():
        creds = Connection.get("airflow_api")  # a read-only Airflow user
        resp = requests.post(
            f"{API_URL}/auth/token",
            json={"username": creds.login, "password": creds.password},
            timeout=10,
        )
        resp.raise_for_status()

        config = airflow_api.Configuration(host=API_URL)
        config.access_token = resp.json()["access_token"]
        with airflow_api.ApiClient(config) as client:
            runs = airflow_api.DagRunApi(client).get_dag_runs(
                dag_id="~", state=["failed"], limit=1
            )
        print(f"Failed DAG runs across all DAGs: {runs.total_entries}")
        return runs.total_entries

    count_failed_runs()


lab_api_client()
