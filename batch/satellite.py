"""Separate Iceberg namespace and half-hour summary per immutable satellite product."""
import re
import sys
from pyspark.sql import SparkSession


def process(spark, path, fixture):
    spark.sql("CREATE NAMESPACE IF NOT EXISTS hydro.satellite")
    rows = spark.read.parquet(path)
    origin = "synthetic" if fixture else "satellite_estimate"
    if not rows.take(1) or rows.where(rows.origin.isNull() | (rows.origin != origin)).take(1):
        raise ValueError("Unexpected origin")
    rows.createOrReplaceTempView("cells")
    spark.sql("CREATE TABLE IF NOT EXISTS hydro.satellite.silver USING iceberg AS SELECT * FROM cells WHERE false")
    spark.sql("""MERGE INTO hydro.satellite.silver t USING cells s ON t.source_sha256=s.source_sha256
        AND t.latitude=s.latitude AND t.longitude=s.longitude WHEN NOT MATCHED THEN INSERT *""")
    spark.sql("""CREATE OR REPLACE TABLE hydro.satellite.gold USING iceberg AS
        SELECT origin,product,source_sha256,granule,start_utc,end_utc,count(*) AS cells,count(depth_mm) AS valid_cells,
        sum(depth_mm*cos(radians(latitude)))/sum(CASE WHEN depth_mm IS NOT NULL THEN cos(radians(latitude)) END)
            AS area_mean_depth_mm, max(rate_mm_h) AS peak_rate_mm_h
        FROM hydro.satellite.silver GROUP BY origin,product,source_sha256,granule,start_utc,end_utc""")
    return spark.table("hydro.satellite.gold")


def main(key):
    fixture = key == "fixture"
    if fixture:
        spark = (SparkSession.builder.config("spark.sql.extensions","org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
                 .config("spark.sql.catalog.hydro","org.apache.iceberg.spark.SparkCatalog")
                 .config("spark.sql.catalog.hydro.type","hadoop")
                 .config("spark.sql.catalog.hydro.warehouse","file:///tmp/synthetic-imerg")
                 .config("spark.sql.shuffle.partitions","2").getOrCreate())
        path = "/fixture/synthetic.parquet"
    else:
        from materialize import session, DB, PASSWORD
        if not re.fullmatch("[0-9a-f]{64}",key):
            raise ValueError("Invalid object identity")
        spark = session()
        path = f"s3a://hydraflow/satellite/subsets/{key}.parquet"
    spark.sparkContext.setLogLevel("WARN")
    try:
        gold = process(spark,path,fixture)
        if fixture:
            row = process(spark,path,fixture).first()
            assert row.cells==4 and row.valid_cells==3 and row.peak_rate_mm_h==3 and .99<row.area_mean_depth_mm<1.01
            print("SYNTHETIC Iceberg merge rerun and area-weighted half-hour summary passed",row)
        else:
            row = gold.filter(gold.source_sha256==key).toJSON().first()
            jvm = spark.sparkContext._gateway.jvm
            props = jvm.java.util.Properties()
            props.setProperty("user","hydra_writer")
            props.setProperty("password",PASSWORD)
            conn = jvm.org.postgresql.Driver().connect(DB,props)
            try:
                conn.createStatement().execute("CREATE TABLE IF NOT EXISTS serving.satellite_summary(sha256 text PRIMARY KEY,summary jsonb NOT NULL)")
                insert = conn.prepareStatement("INSERT INTO serving.satellite_summary VALUES (?,?::jsonb) ON CONFLICT DO NOTHING")
                insert.setString(1,key)
                insert.setString(2,row)
                insert.executeUpdate()
                print("Satellite summary",row)
            finally:
                conn.close()
    finally:
        spark.stop()


if __name__=="__main__":
    main(sys.argv[1])
