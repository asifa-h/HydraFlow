"""Read-only monitoring API backed by committed PostgreSQL facts."""
import json
import logging
import os
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from backend.indicators import assess
from backend.replay_api import router as replay_router
from pathlib import Path
from typing import Literal

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.staticfiles import StaticFiles
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool, PoolTimeout
from psycopg import OperationalError

pool = ConnectionPool(conninfo="", kwargs={"host": "postgres", "dbname": "hydraflow", "user": "hydra_reader",
    "password": os.environ.get("READER_PASSWORD", ""), "connect_timeout": 4, "row_factory": dict_row,
    "options": "-c statement_timeout=5000"}, min_size=0, max_size=5, timeout=5, open=False)


@asynccontextmanager
async def lifespan(app):
    pool.open()
    yield
    pool.close()


app = FastAPI(title="HydraFlow research monitoring API", version="0.1.0", lifespan=lifespan)
app.include_router(replay_router)
Origin = Literal["observed", "forecast", "reanalysis", "synthetic"]


@app.middleware("http")
async def correlation(request: Request, call_next):
    trace = str(uuid.uuid4())
    response = await call_next(request)
    response.headers["X-Request-ID"] = trace
    response.headers["X-Content-Type-Options"] = "nosniff"
    response.headers["Referrer-Policy"] = "no-referrer"
    response.headers["X-Frame-Options"] = "DENY"
    response.headers["Permissions-Policy"] = "geolocation=(), camera=(), microphone=()"
    if request.url.path.startswith("/api/"):
        response.headers["Cache-Control"] = "no-store"
    elif request.url.path not in ("/docs","/redoc","/docs/oauth2-redirect"):
        response.headers["Content-Security-Policy"] = (
            "default-src 'self'; object-src 'none'; base-uri 'none'; frame-ancestors 'none'; "
            "style-src 'self' 'unsafe-inline'; img-src 'self' data: blob:; worker-src 'self' blob:; connect-src 'self' blob:")
    route = getattr(request.scope.get("route"), "path", "static")
    logging.getLogger("uvicorn.error").info(json.dumps({"trace": trace, "route": route, "status": response.status_code}))
    return response


def query(sql, params=()):
    try:
        with pool.connection() as conn:
            return conn.execute(sql, params).fetchall()
    except (PoolTimeout, OperationalError) as error:
        raise HTTPException(503, "Serving database unavailable") from error


@app.get("/api/v1/health/live")
def live():
    return {"status": "live"}


@app.get("/api/v1/health/ready")
def ready():
    query("SELECT 1")
    return {"status": "ready"}


@app.get("/api/v1/overview")
def overview():
    totals = query("""SELECT count(*) AS revisions, count(*) FILTER(WHERE origin!='synthetic') AS real_revisions,
        count(*) FILTER(WHERE origin='synthetic') AS synthetic_revisions, count(DISTINCT source) AS sources,
        count(DISTINCT (source,site)) FILTER(WHERE origin='observed') AS observed_stations,
        max(received) AS latest_ingestion FROM serving.observation""")[0]
    runs = query("SELECT id,finished,observations,silver_snapshot::text,gold_snapshot::text FROM serving.batch_run ORDER BY finished DESC LIMIT 1")
    return {**totals, "latest_batch": runs[0] if runs else None}


@app.get("/api/v1/sources")
def sources():
    return query("""SELECT source,origin,count(*) AS revisions,min(event_time) AS first_valid,max(event_time) AS last_valid,
        max(received) AS last_ingestion FROM serving.observation GROUP BY source,origin ORDER BY source""")


@app.get("/api/v1/stations")
def stations():
    return query("""SELECT source,site,origin,latitude,longitude,payload #>> '{location,kind}' AS location_kind,
        count(*) AS revisions,max(event_time) AS last_valid FROM serving.observation
        GROUP BY source,site,origin,latitude,longitude,payload #>> '{location,kind}' ORDER BY site,source""")


@app.get("/api/v1/observations")
def observations(source: str | None = Query(None, max_length=100), origin: Origin | None = None,
                 site: str | None = Query(None, max_length=100), kind: str | None = Query(None, max_length=100),
                 start: datetime | None = None, end: datetime | None = None,
                 limit: int = Query(50, ge=1, le=500), offset: int = Query(0, ge=0, le=1000000)):
    if any(t and t.tzinfo is None for t in (start, end)):
        raise HTTPException(422, "Date filters require UTC offsets")
    if start and end and start > end:
        raise HTTPException(422, "Start must precede end")
    clauses, params = [], []
    for field, value in (("source",source),("origin",origin),("site",site),("kind",kind)):
        if value is not None:
            clauses.append(field + "=%s")
            params.append(value)
    for op, value in ((">=",start),("<=",end)):
        if value is not None:
            clauses.append("event_time" + op + "%s")
            params.append(value)
    where = " WHERE " + " AND ".join(clauses) if clauses else ""
    rows = query("SELECT * FROM serving.observation" + where +
                 " ORDER BY event_time DESC,event_id LIMIT %s OFFSET %s", (*params,limit+1,offset))
    return {"items": rows[:limit], "next_offset": offset+limit if len(rows)>limit else None}


@app.get("/api/v1/replay")
def replay_sessions():
    return query("SELECT * FROM replay.session ORDER BY created DESC LIMIT 100")


@app.get("/api/v1/replay/status")
def replay_status():
    return query("""SELECT EXISTS(SELECT 1 FROM replay.heartbeat WHERE worker='kafka'
        AND seen>now()-interval '20 seconds') AS online""")[0]


@app.get("/api/v1/replay/series")
def replay_series():
    return query("""SELECT source,site,kind,min(event_time) AS first,max(event_time) AS last,count(*) AS count
        FROM serving.observation WHERE origin IN ('reanalysis','observed')
        GROUP BY source,site,kind ORDER BY source,site,kind LIMIT 1000""")


@app.get("/api/v1/batches")
def batches():
    return query("SELECT id,finished,observations,silver_snapshot::text,gold_snapshot::text FROM serving.batch_run ORDER BY finished DESC LIMIT 50")


@app.get("/api/v1/quarantine")
def quarantine(limit: int = Query(50, ge=1, le=250)):
    return query("""SELECT topic,partition_id,offset_id,source,stored_at,payload FROM serving.kafka_document
        WHERE topic='hydro.dead-letter' ORDER BY stored_at DESC,partition_id,offset_id DESC LIMIT %s""", (limit,))


@app.get("/api/v1/official-alerts")
def alerts(active_only: bool = True, limit: int = Query(50, ge=1, le=250)):
    return query("""WITH versions AS (
        SELECT DISTINCT ON(record_key) record_key,payload,stored_at FROM serving.kafka_document
        WHERE topic='hydro.official-alerts.raw' ORDER BY record_key,stored_at DESC,offset_id DESC)
        SELECT payload,stored_at FROM versions WHERE (NOT %s OR (payload->>'expires')::timestamptz>now())
        ORDER BY stored_at DESC LIMIT %s""", (active_only, limit))


@app.get("/api/v1/indicators")
def indicators():
    rows = query("""WITH latest AS (
        SELECT DISTINCT ON(source,site,kind,unit,series_id)
          source,site,kind,unit,value,event_time,series_id,observed_datum
        FROM (
          SELECT source,site,kind,unit,value,event_time,received,event_id,
            COALESCE(payload #>> '{metadata,resource_id}',payload #>> '{metadata,source_record_id}') AS series_id,
            payload #>> '{measurement,reference_datum}' AS observed_datum,
            CASE WHEN source='usgs-continuous' THEN revision::timestamptz ELSE received END AS revision_time
          FROM serving.observation WHERE origin='observed' AND kind IN ('river_water_level','river_discharge')
        ) AS samples
        ORDER BY source,site,kind,unit,series_id,event_time DESC,revision_time DESC,received DESC,event_id DESC)
        SELECT l.*,t.source_reference,t.datum,t.max_age_seconds,t.watch,t.elevated,t.high FROM latest l
        LEFT JOIN serving.station_threshold t USING (source,site,series_id,kind,unit)
        ORDER BY l.source,l.site,l.kind LIMIT 500""")
    now = datetime.now(timezone.utc)
    return [assess(row,now) for row in rows]


@app.get("/api/v1/cdc")
def cdc_status():
    from urllib.request import urlopen
    if not query("SELECT to_regclass('cdc.history') IS NOT NULL AS present")[0]["present"]:
        return {"state": "unconfigured", "recent": []}
    slot = query("""SELECT active, wal_status, pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::bigint retained_bytes
                    FROM pg_replication_slots WHERE slot_name='hydra_config_v1'""")
    heartbeat = query("SELECT seen,seen > now()-interval '40 seconds' AS fresh FROM cdc.heartbeat")
    recent = query("""SELECT topic,op,partition_id,offset_id,source_ms,applied_at,
                    entity->>'source' AS source FROM cdc.history ORDER BY applied_at DESC LIMIT 20""")
    try:
        with urlopen("http://connect:8083/connectors/hydra-config/status", timeout=2) as response:
            status = json.load(response)
        healthy = (status["connector"]["state"] == "RUNNING" and len(status["tasks"]) == 1
                   and status["tasks"][0]["state"] == "RUNNING")
        state = "operational" if (healthy and slot and slot[0]["active"] and heartbeat and heartbeat[0]["fresh"]) else "degraded"
    except (OSError, ValueError, KeyError, TypeError):
        state = "degraded" if slot and slot[0]["active"] else "stopped"
    return {"state": state, "recent": recent, "slot": slot[0] if slot else None,
            "last_poll": heartbeat[0]["seen"] if heartbeat else None}


@app.get("/api/v1/lineage")
def lineage_status():
    from backend.lineage import status
    return status()


@app.get("/api/v1/quality")
def quality_status():
    from urllib.request import urlopen
    if not query("SELECT to_regclass('serving.quality_report') IS NOT NULL AS present")[0]["present"]:
        return {"state":"unconfigured","reports":[]}
    reports = query("SELECT checked_at,report FROM serving.quality_report ORDER BY checked_at DESC LIMIT 10")
    try:
        with urlopen("http://quality:8091/ready",timeout=2) as response:
            state = "operational" if response.status==204 else "degraded"
    except OSError:
        state = "stopped"
    return {"state":state,"reports":reports}


@app.get("/api/v1/satellite")
def satellite_summaries():
    if not query("SELECT to_regclass('serving.satellite_summary') IS NOT NULL AS present")[0]["present"]:
        return {"state":"unconfigured","items":[]}
    items = query("""SELECT summary FROM serving.satellite_summary
                  WHERE summary->>'origin'='satellite_estimate' ORDER BY summary->>'start_utc' DESC LIMIT 96""")
    return {"state":"operational" if items else "unconfigured","items":[r["summary"] for r in items]}


def read_report(name, key):
    path = Path("/reports") / name
    try:
        if path.is_symlink() or path.stat().st_size > 1_048_576:
            raise ValueError("Invalid report")
        data = json.loads(path.read_bytes())
        if not isinstance(data, dict) or not isinstance(data.get(key), list):
            raise ValueError("Incomplete report")
        return {"state": "archived" if data[key] else "unconfigured",
                key: data[key], "checkedAt": data.get("checkedAt")}
    except FileNotFoundError:
        return {"state": "unconfigured", key: []}
    except (ValueError, OSError):
        return {"state": "degraded", key: []}


@app.get("/api/v1/engineering")
def engineering():
    stats = None
    if query("SELECT to_regclass('serving.processed_archive') IS NOT NULL AS present")[0]["present"]:
        stats = query("""SELECT count(*) objects, coalesce(sum(bytes),0)::bigint bytes
                           FROM serving.processed_archive""")[0]
        stats["batches"] = query("""SELECT finished,archive_objects,archive_bytes,archive_rows,observations
                                      FROM serving.batch_run WHERE archive_objects IS NOT NULL
                                      ORDER BY finished DESC LIMIT 8""")
    return {"storage": stats, "experiments": read_report("experiments.json", "runs"),
            "registry": read_report("registry.json", "artifacts")}


if Path("/app/web/index.html").is_file():
    app.mount("/", StaticFiles(directory="/app/web", html=True), name="control-center")
