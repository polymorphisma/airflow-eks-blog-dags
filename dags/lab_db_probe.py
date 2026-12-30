"""Shots 3 and 4: what a task pod can see and reach of the metadata database.

Every check reports its result and succeeds, so one run shows all three answers.
Secrets are never printed; only the scheme and host are shown.
"""
import os
import re
import socket
from datetime import datetime

from airflow.sdk import Variable, dag, task


def _mask(uri: str | None) -> str:
    if not uri:
        return "<not set>"
    return re.sub(r"//[^@/]*@", "//***:***@", uri)


@dag(schedule=None, start_date=datetime(2026, 1, 1), catchup=False, tags=["blog-lab"])
def lab_db_probe():
    @task(retries=0)
    def check_env():
        # What the task process sees (the Task SDK overwrites SQL_ALCHEMY_CONN here)
        for name in ("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN", "AIRFLOW_CONN_AIRFLOW_DB"):
            print(f"task process  {name} = {_mask(os.environ.get(name))}")
        # What the pod was started with (PID 1 is the supervisor, same Unix user)
        try:
            raw = open("/proc/1/environ", "rb").read().split(b"\0")
            env1 = dict(e.decode().split("=", 1) for e in raw if b"=" in e)
            for name in ("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN", "AIRFLOW_CONN_AIRFLOW_DB"):
                print(f"pod (PID 1)   {name} = {_mask(env1.get(name))}")
        except OSError as exc:
            print(f"pod (PID 1)   unreadable: {exc}")

    @task(retries=0)
    def check_airflow_db_connection():
        try:
            from airflow.providers.postgres.hooks.postgres import PostgresHook

            count = PostgresHook(postgres_conn_id="airflow_db").get_first(
                "select count(*) from dag_run"
            )[0]
            print(f"RESULT: metadata DB REACHABLE via 'airflow_db' connection, dag_run rows = {count}")
        except Exception as exc:  # report, do not fail
            print(f"RESULT: metadata DB NOT reachable via 'airflow_db': {type(exc).__name__}: {exc}")

    @task(retries=0)
    def check_tcp_5432():
        host = Variable.get("lab_db_host")
        try:
            with socket.create_connection((host, 5432), timeout=5):
                print(f"RESULT: TCP {host}:5432 OPEN")
        except OSError as exc:
            print(f"RESULT: TCP {host}:5432 BLOCKED ({type(exc).__name__}: {exc})")

    check_env() >> check_airflow_db_connection() >> check_tcp_5432()


lab_db_probe()
