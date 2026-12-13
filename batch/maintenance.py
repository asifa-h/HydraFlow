"""Inspect Iceberg with non-destructive retention previews and optional file rewrites."""
import argparse
import json
from materialize import session, snapshot, PASSWORD, DB


def inspect(spark, table, days):
    name = "hydro."+table
    head = snapshot(spark,table)
    files = spark.sql(f"""SELECT count(*) files, sum(file_size_in_bytes) bytes,
                   count_if(file_size_in_bytes < 16777216) small_files
                   FROM {name}.files WHERE content=0""").first().asDict()
    history = spark.sql(f"""SELECT count(*) snapshots,
             count_if(committed_at < current_timestamp() - INTERVAL {days} DAYS AND snapshot_id <> {head})
             older_noncurrent FROM {name}.snapshots""").first().asDict()
    orphans = spark.sql(f"""CALL hydro.system.remove_orphan_files(table => '{table}',
                       dry_run => true)""").count()
    return dict(name=table, snapshot=str(head), orphan_candidates=orphans, **files, **history)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--compact-silver", action="store_true")
    p.add_argument("--retention-days", type=int, choices=range(30,366), default=90, metavar="30..365")
    args = p.parse_args()
    spark = session()
    spark.sparkContext.setLogLevel("WARN")
    jvm = spark.sparkContext._gateway.jvm
    props = jvm.java.util.Properties()
    props.setProperty("user","hydra_writer")
    props.setProperty("password",PASSWORD)
    conn = jvm.org.postgresql.Driver().connect(DB,props)
    try:
        locked = conn.createStatement().executeQuery("SELECT pg_try_advisory_lock(932041)")
        if not locked.next() or not locked.getBoolean(1):
            raise RuntimeError("A materialization is running")
        for table in ("bronze.validated_log","gold.daily","silver.measurements"):
            report = inspect(spark,table,args.retention_days)
            print("INVENTORY",json.dumps(report),flush=True)
        if args.compact_silver:
            rewrite = spark.sql("""CALL hydro.system.rewrite_data_files(
                table=>'silver.measurements', options=>map('min-input-files','2',
                'target-file-size-bytes','67108864','max-concurrent-file-group-rewrites','1'))""").first()
            before = spark.sql(f"SELECT * FROM hydro.silver.measurements VERSION AS OF {report['snapshot']}")
            after = spark.table("hydro.silver.measurements")
            if before.exceptAll(after).take(1) or after.exceptAll(before).take(1):
                raise RuntimeError("Compaction changed the row multiset")
            print("REWRITE",json.dumps({**rewrite.asDict(),"rows":after.count(),
                   "after":inspect(spark,"silver.measurements",args.retention_days)}))
    finally:
        conn.close()
        spark.stop()


if __name__=="__main__":
    main()
