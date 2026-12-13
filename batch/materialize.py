"""Materialize an archived validated Kafka stream as Parquet-backed Iceberg tables."""
import os
import sys
import time
import uuid
from pyspark.sql import SparkSession, functions as F

DB = "jdbc:postgresql://postgres:5432/hydraflow"
PASSWORD = os.environ["WRITER_PASSWORD"]
FIELDS = {
    "event_id": "event_id", "logical_id": "metadata.logical_id", "revision": "metadata.revision",
    "source": "source", "origin": "data_origin", "site": "sensor_id", "kind": "event_type",
    "event_time": "event_time", "received": "ingestion_time", "value": "measurement.value",
    "unit": "measurement.unit", "latitude": "location.latitude", "longitude": "location.longitude",
}


def session():
    settings = {
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        "spark.sql.catalog.hydro": "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.hydro.catalog-impl": "org.apache.iceberg.jdbc.JdbcCatalog",
        "spark.sql.catalog.hydro.uri": DB,
        "spark.sql.catalog.hydro.jdbc.user": "hydra_writer",
        "spark.sql.catalog.hydro.jdbc.schema-version": "V1",
        "spark.sql.catalog.hydro.jdbc.password": PASSWORD,
        "spark.sql.catalog.hydro.warehouse": "s3a://hydraflow/warehouse",
        "spark.hadoop.fs.s3a.endpoint": "http://minio:9000",
        "spark.hadoop.fs.s3a.connection.ssl.enabled": "false",
        "spark.hadoop.fs.s3a.path.style.access": "true",
        "spark.hadoop.fs.s3a.aws.credentials.provider": "com.amazonaws.auth.EnvironmentVariableCredentialsProvider",
        "spark.sql.session.timeZone": "UTC",
        "spark.sql.shuffle.partitions": "2",
        "spark.sql.sources.parallelPartitionDiscovery.parallelism": "4",
    }
    builder = SparkSession.builder.appName("HydraFlow materialization")
    for key, value in settings.items():
        builder = builder.config(key, value)
    return builder.getOrCreate()


def pending_objects(spark, conn):
    # Object keys are immutable. A later key can contain earlier event times and offsets.
    processed = {}
    rows = conn.createStatement().executeQuery("SELECT object_path,bytes FROM serving.processed_archive")
    while rows.next():
        processed[rows.getString(1)] = rows.getLong(2)
    rows.close()
    root = spark._jvm.org.apache.hadoop.fs.Path("s3a://hydraflow/bronze/kafka/hydro.environment.validated")
    fs = root.getFileSystem(spark._jsc.hadoopConfiguration())
    listing = fs.listFiles(root, True)
    pending = {}
    while listing.hasNext():
        item = listing.next()
        name = item.getPath().toString()
        if not name.endswith((".json",".jsonl",".jsonl.gz")):
            continue
        size = item.getLen()
        if name in processed:
            if size != processed[name]:
                raise ValueError("Previously processed object changed size")
        else:
            pending[name] = size
    if not processed and not pending:
        raise ValueError("No validated archive available")
    return pending


def unchanged(conn, run, started):
    # Reuse only a successful receipt tied to the current serving row count.
    statement = conn.prepareStatement("""INSERT INTO serving.batch_run
        (id,finished,observations,silver_snapshot,gold_snapshot,elapsed_seconds,new_revisions,
        archive_objects,archive_bytes,archive_rows)
        SELECT ?::uuid,clock_timestamp(),observations,silver_snapshot,gold_snapshot,?,0,0,0,0 FROM
          (SELECT * FROM serving.batch_run ORDER BY finished DESC LIMIT 1) previous
        WHERE observations=(SELECT count(*) FROM serving.observation)""")
    statement.setString(1, run)
    statement.setDouble(2, time.monotonic()-started)
    if statement.executeUpdate() != 1:
        raise ValueError("No matching prior publication for unchanged inputs")
    statement.close()


def lake(spark, objects):
    sql = spark.sql
    for name in ["bronze", "silver", "gold"]:
        sql(f"CREATE NAMESPACE IF NOT EXISTS hydro.{name}")
    sql("""CREATE TABLE IF NOT EXISTS hydro.bronze.validated_log
        (topic STRING, partition_id INT, offset_id BIGINT, payload STRING) USING iceberg""")
    archived = spark.read.text(sorted(objects))
    incoming = archived.selectExpr("get_json_object(value,'$.topic') topic",
        "cast(get_json_object(value,'$.partition') as int) partition_id",
        "cast(get_json_object(value,'$.offset') as bigint) offset_id",
        "get_json_object(value,'$.payload') payload").cache()
    scanned = incoming.count()
    if not scanned or incoming.where("topic IS NULL OR topic != 'hydro.environment.validated' OR "
        "partition_id IS NULL OR offset_id IS NULL OR get_json_object(payload,'$.event_id') IS NULL").take(1):
        raise ValueError("Invalid validated archive envelope")
    incoming.dropDuplicates(["topic","partition_id","offset_id"]).createOrReplaceTempView("incoming")
    sql("""MERGE INTO hydro.bronze.validated_log t USING incoming s
        ON t.topic=s.topic AND t.partition_id=s.partition_id AND t.offset_id=s.offset_id
        WHEN NOT MATCHED THEN INSERT *""")
    rows = spark.table("incoming")
    cols = []
    for name, path in FIELDS.items():
        dtype = {"event_time": "timestamp", "received": "timestamp", "latitude": "double",
                 "longitude": "double", "value": "double"}.get(name, "string")
        cols.append(F.get_json_object("payload", "$." + path).cast(dtype).alias(name))
    rows.select(*cols, "payload").createOrReplaceTempView("parsed")
    sql("""CREATE TABLE IF NOT EXISTS hydro.silver.measurements USING iceberg
        PARTITIONED BY (months(event_time)) AS SELECT * FROM parsed WHERE false""")
    sql("""MERGE INTO hydro.silver.measurements t USING
        (SELECT * FROM (SELECT p.*,row_number() OVER(PARTITION BY event_id ORDER BY received,payload) n FROM parsed p) q WHERE n=1) s
        ON t.event_id=s.event_id WHEN NOT MATCHED THEN INSERT (""" + ",".join([*FIELDS,"payload"]) + ") VALUES (" +
        ",".join("s."+col for col in [*FIELDS,"payload"]) + ")")
    sql("""CREATE OR REPLACE TABLE hydro.gold.daily USING iceberg AS
        WITH versions AS (
          SELECT *, row_number() OVER(PARTITION BY logical_id ORDER BY
            CASE WHEN source='usgs-continuous' THEN cast(revision AS timestamp) ELSE received END DESC, received DESC, event_id DESC) n
          FROM hydro.silver.measurements WHERE origin!='synthetic')
        SELECT source,origin,site,kind,unit,to_date(event_time) day,count(*) samples,min(value) minimum,
               max(value) maximum,avg(value) mean,
               CASE WHEN kind IN ('rain','precipitation') THEN sum(value) END total_mm
        FROM versions WHERE n=1 GROUP BY source,origin,site,kind,unit,to_date(event_time)""")
    changed = spark.table("parsed").select("event_id").distinct()
    return spark.table("hydro.silver.measurements").join(changed, "event_id", "left_semi"), scanned


def snapshot(spark, table):
    return spark.sql(f"SELECT snapshot_id FROM hydro.{table}.snapshots ORDER BY committed_at DESC LIMIT 1").first()[0]


def publish(spark, conn, rows, run, started, objects, scanned):
    # Stage appends can repeat after a task retry. The final transaction resolves duplicate event IDs.
    rows.withColumn("run_key", F.lit(run)).write.jdbc(DB, "serving.stage", mode="append",
        properties={"user": "hydra_writer", "password": PASSWORD, "driver": "org.postgresql.Driver"})
    conn.setAutoCommit(False)
    try:
        statement = conn.prepareStatement("""WITH added AS (
            INSERT INTO serving.observation
            SELECT DISTINCT ON(event_id) event_id,logical_id,revision,source,origin,site,kind,event_time,
            received,value,unit,latitude,longitude,payload::jsonb FROM serving.stage WHERE run_key=?
            ORDER BY event_id,received ON CONFLICT(event_id) DO NOTHING
            RETURNING received, origin)
            INSERT INTO serving.batch_run(id,finished,observations,silver_snapshot,gold_snapshot,
                elapsed_seconds,new_revisions,max_publish_delay_seconds)
            SELECT ?::uuid,clock_timestamp(),(SELECT count(*) FROM serving.observation) + count(*),?,?,?,count(*),
                   max(extract(epoch FROM clock_timestamp() - received)) FILTER (WHERE origin <> 'synthetic')
            FROM added""")
        # The data-modifying CTE and the outer query see the same pre-insert snapshot.
        statement.setString(1, run)
        statement.setString(2, run)
        statement.setLong(3, snapshot(spark, "silver.measurements"))
        statement.setLong(4, snapshot(spark, "gold.daily"))
        statement.setDouble(5, time.monotonic() - started)
        statement.executeUpdate()
        statement.close()
        statement = conn.prepareStatement("DELETE FROM serving.stage WHERE run_key=?")
        statement.setString(1, run)
        statement.executeUpdate()
        statement.close()
        marker = conn.prepareStatement("INSERT INTO serving.processed_archive VALUES (?,?,?::uuid)")
        for path, size in objects.items():
            marker.setString(1,path)
            marker.setLong(2,size)
            marker.setString(3,run)
            marker.addBatch()
        marker.executeBatch()
        marker.close()
        metrics = conn.prepareStatement("""UPDATE serving.batch_run SET archive_objects=?,archive_bytes=?,
            archive_rows=?,elapsed_seconds=? WHERE id=?::uuid""")
        metrics.setInt(1,len(objects))
        metrics.setLong(2,sum(objects.values()))
        metrics.setLong(3,scanned)
        metrics.setDouble(4,time.monotonic()-started)
        metrics.setString(5,run)
        metrics.executeUpdate()
        metrics.close()
        conn.commit()
    except Exception:
        conn.rollback()
        raise


def main(run):
    started = time.monotonic()
    spark = session()
    spark.sparkContext.setLogLevel("WARN")
    jvm = spark.sparkContext._gateway.jvm
    props = jvm.java.util.Properties()
    props.setProperty("user", "hydra_writer")
    props.setProperty("password", PASSWORD)
    conn = jvm.org.postgresql.Driver().connect(DB, props)
    try:
        conn.createStatement().execute("SELECT pg_advisory_lock(932041)")
        check = conn.prepareStatement("SELECT 1 FROM serving.batch_run WHERE id=?::uuid")
        check.setString(1, run)
        if not check.executeQuery().next():
            pending = pending_objects(spark,conn)
            if pending:
                rows, scanned = lake(spark,pending)
                publish(spark,conn,rows,run,started,pending,scanned)
            else:
                unchanged(conn,run,started)
    finally:
        conn.close()
        spark.stop()


if __name__ == "__main__":
    main(str(uuid.UUID(sys.argv[1])))
