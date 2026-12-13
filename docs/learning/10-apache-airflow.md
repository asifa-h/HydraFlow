# Apache Airflow

Airflow schedules finite workflows. A DAG run holds task instances and their states for one logical execution.

The hourly DAG sends a fixed request to an internal Spark worker. A UUID derived from the Airflow run ID links retries to the same publication.

## Follow the implementation

Read orchestration/dags/materialize.py and compose.orchestration.yml. materialize calls the internal service with a timeout and validates its response. The local SequentialExecutor serializes work and stores metadata in a project SQLite volume.

## Run an experiment

```powershell
docker compose --profile '*' exec airflow airflow dags list-runs -d hydraflow_materialize -o json
```

Locate the matching serving.batch_run ID and compare completion timestamps.

## Debugging and recovery

A failed request causes a bounded retry. Read task logs and correlate them with batch logs before changing the schedule.

## Interview, exercise and assessment

Should a continuously running Kafka consumer be an hourly task? Its independent lifecycle requires a service. Explain how catchup=False and max_active_runs=1 affect a laptop that was offline overnight. To check your answer, identify the input, durable output and failure boundary using a concrete project record. Use the chapter number in LEARNING_ROADMAP.md to place this exercise in the sequence.

[Official reference](https://airflow.apache.org/docs/apache-airflow/2.10.5/core-concepts/dags.html)

## Follow a publication receipt

The SequentialExecutor schedules a bounded Spark request, while the streaming job continues independently. See [the quality procedure](../runbooks/quality.md) before enabling HYDRA_QUALITY. The downstream task reads the publication ID via XCom and checks the report against it. Use airflow dags list-runs -d hydraflow_materialize inside the scheduler to distinguish a healthy scheduler from successful work.

**Independent exercise**

Unit-test quality_check with a fake task instance and local stub response. Return a different batch ID, a structural failure and a freshness warning. Verify the first two fail the task. Why is the serving transaction still visible when this downstream test fails?
