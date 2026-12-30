"""Shot 1: Airflow 2 style direct ORM access. Expected to fail on Airflow 3."""
from datetime import datetime

from airflow.decorators import dag, task
from airflow.models import DagRun
from airflow.utils.session import create_session


@dag(schedule=None, start_date=datetime(2026, 1, 1), catchup=False, tags=["blog-lab"])
def lab_old_db_access():
    @task(retries=0)
    def count_failed_runs():
        with create_session() as session:
            return session.query(DagRun).filter(DagRun.state == "failed").count()

    count_failed_runs()


lab_old_db_access()
