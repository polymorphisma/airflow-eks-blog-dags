"""Shots 5, 11, 13, 14, 15: a burst of task pods on Karpenter nodes, plus AWS identity."""
import os
import time
from datetime import datetime

from airflow.sdk import dag, task


@dag(schedule=None, start_date=datetime(2026, 1, 1), catchup=False, tags=["blog-lab"])
def lab_burst():
    @task(retries=0)
    def whoami():
        import boto3

        print("AWS env vars (names only):", sorted(k for k in os.environ if k.startswith("AWS_")))
        print("Static keys present:", "AWS_ACCESS_KEY_ID" in os.environ)
        arn = boto3.client("sts").get_caller_identity()["Arn"]
        print("Caller identity:", arn.split(":")[-1])

    @task(retries=0)
    def sleepy(i: int):
        print(f"task {i} on node {os.environ.get('HOSTNAME')}")
        time.sleep(150)
        return i

    whoami() >> sleepy.expand(i=list(range(6)))


lab_burst()
