"""Local full-table checks over a single consistent, current publication."""
import json
import os
import uuid
from http.server import BaseHTTPRequestHandler, HTTPServer

import great_expectations as gx
import pandas as pd
import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

UNITS = {"rain":"mm","precipitation":"mm","air_temperature":"°C","temperature_2m":"°C",
         "relative_humidity":"%","relative_humidity_2m":"%","wind_speed":"km/h","wind_speed_10m":"km/h",
         "barometric_pressure":"hPa","surface_pressure":"hPa","river_water_level":"m",
         "river_discharge":"m³/s","reservoir_discharge":"m³/s"}


def expectations(frame):
    context = gx.get_context(mode="ephemeral")
    source = context.data_sources.add_pandas(name="committed")
    asset = source.add_dataframe_asset(name="observations")
    batch = asset.add_batch_definition_whole_dataframe(name="all_rows").get_batch(
        batch_parameters={"dataframe":frame})
    e = gx.expectations
    rules = [("columns",e.ExpectTableColumnsToMatchSet(column_set=[
        "event_id","logical_id","revision","kind","site","source","event_time","received","unit",
        "latitude","longitude","canonical","valid_time","same_unit","reference_ok"],exact_match=True)),
        ("unique_event",e.ExpectColumnValuesToBeUnique(column="event_id")),
        ("unique_revision",e.ExpectColumnValuesToBeUnique(column="canonical")),
        ("latitude",e.ExpectColumnValuesToBeBetween(column="latitude",min_value=-90,max_value=90)),
        ("longitude",e.ExpectColumnValuesToBeBetween(column="longitude",min_value=-180,max_value=180)),
        ("measurement_kind",e.ExpectColumnValuesToBeInSet(column="kind",value_set=list(UNITS)))]
    for field in ("source","site","event_id","logical_id","revision","event_time","received","latitude","longitude","unit","kind"):
        rules.append(("present_"+field,e.ExpectColumnValuesToNotBeNull(column=field)))
    for field in ("valid_time","same_unit","reference_ok"):
        rules.append((field,e.ExpectColumnValuesToBeInSet(column=field,value_set=[True])))
    checks = []
    for name, rule in rules:
        result = batch.validate(rule)
        checks.append({"name":name,"passed":bool(result.success),
                       "unexpected":result.result.get("unexpected_count")})
    return checks


def validate(run):
    with psycopg.connect(host="postgres",dbname="hydraflow",user="hydra_quality",
                         password=os.environ["QUALITY_PASSWORD"],row_factory=dict_row) as conn:
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        receipt = conn.execute("SELECT id,observations FROM serving.batch_run ORDER BY finished DESC LIMIT 1").fetchone()
        if not receipt or str(receipt["id"]) != run:
            raise ValueError("Only the latest completed publication can be validated")
        if not 1 <= receipt["observations"] <= 50000:
            raise ValueError("Local full-table quality limit is 50000 records")
        rows = conn.execute("""SELECT event_id,logical_id,revision,kind,site,source,event_time,received,unit,
            latitude,longitude, jsonb_build_array(logical_id,revision)::text canonical,
            isfinite(event_time) AND isfinite(received) AS valid_time,
            COALESCE(source<>'' AND site<>'' AND payload->>'event_id'=event_id AND payload->>'source'=source
            AND payload->>'sensor_id'=site AND payload#>>'{metadata,kafka,offset}' IS NOT NULL
            AND payload#>>'{metadata,kafka,partition}' IS NOT NULL AND payload#>>'{metadata,kafka,topic}' IS NOT NULL
            AND payload#>>'{metadata,logical_id}'=logical_id AND payload#>>'{metadata,revision}'=revision,false) reference_ok
            FROM serving.observation""").fetchall()
        if len(rows) != receipt["observations"]:
            raise ValueError("Serving count changed")
        frame = pd.DataFrame(rows)
        frame["same_unit"] = frame["kind"].map(UNITS) == frame["unit"]
        checks = expectations(frame)
        ages = conn.execute("""SELECT source,round(extract(epoch FROM now()-max(received)))::bigint age_seconds
           FROM serving.observation WHERE origin!='synthetic' GROUP BY source ORDER BY source""").fetchall()
        freshness = {item["source"]:item["age_seconds"] for item in ages}
        stale = [source for source,age in freshness.items() if age<0 or age>86400]
        status = "failed" if not all(c["passed"] for c in checks) else "warning" if stale else "passed"
        report = dict(batch=run,status=status,rows=len(frame),checks=checks,age_seconds=freshness,
                      older_or_future=stale)
        conn.execute("""INSERT INTO serving.quality_report(batch_id,status,report) VALUES(%s,%s,%s)
            ON CONFLICT(batch_id) DO UPDATE SET checked_at=clock_timestamp(), status=excluded.status,
            report=excluded.report""",(run,status,Jsonb(report)))
        return report


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path != "/ready":
            return self.send_error(404)
        self.send_response(204)
        self.end_headers()

    def do_POST(self):
        if self.path != "/validate":
            return self.send_error(404)
        try:
            size = int(self.headers.get("Content-Length","0"))
            if not 0<size<=128:
                raise ValueError()
            run = str(uuid.UUID(json.loads(self.rfile.read(size))["run_id"]))
            report = validate(run)
        except (ValueError,KeyError,TypeError,AttributeError):
            return self.send_error(409,"Expected a current, bounded publication UUID")
        self.send_response(200)
        self.send_header("Content-Type","application/json")
        self.end_headers()
        self.wfile.write(json.dumps(report).encode())


if __name__=="__main__":
    HTTPServer(("0.0.0.0",8091),Handler).serve_forever()
