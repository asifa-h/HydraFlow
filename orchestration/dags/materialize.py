"""Airflow owns bounded batch work. The stream job has its own lifecycle."""
import json
import uuid
from datetime import timedelta
from urllib.request import Request, urlopen

import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.exceptions import AirflowException


def materialize(run_id, **_):
    identity = str(uuid.uuid5(uuid.NAMESPACE_URL, "hydraflow/materialize/" + run_id))
    request = Request("http://batch:8090/materialize", data=json.dumps({"run_id": identity}).encode(),
                      headers={"Content-Type": "application/json"}, method="POST")
    with urlopen(request, timeout=930) as response:
        result = json.load(response)
    if result.get("run_id") != identity or result.get("status") != "completed":
        raise AirflowException("Spark did not confirm publication of this run")
    return result


with DAG("hydraflow_materialize", start_date=pendulum.datetime(2025, 1, 1, tz="UTC"), schedule="@hourly",
         catchup=False, max_active_runs=1, default_args={"retries": 2, "retry_delay": timedelta(minutes=2)},
         tags=["hydraflow", "iceberg"]) as dag:
    PythonOperator(task_id="archive_to_lakehouse_and_serving", python_callable=materialize,
                   execution_timeout=timedelta(minutes=17))
