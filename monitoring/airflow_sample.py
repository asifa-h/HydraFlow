"""Executed inside the scheduler by the project-scoped resource sampler."""
import json
import sqlite3

with sqlite3.connect("file:/opt/airflow/airflow.db?mode=ro", uri=True, timeout=4) as db:
    rows = db.execute("""
        SELECT state, count(*) FROM task_instance
        WHERE dag_id='hydraflow_materialize' AND state IN ('failed', 'success')
        GROUP BY state""")
    print(json.dumps(dict(rows)))
