"""Read-only monitoring API backed by committed PostgreSQL facts."""
import json
import logging
import os
import uuid
from contextlib import asynccontextmanager
from datetime import datetime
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
Origin = Literal["observed", "forecast", "reanalysis", "synthetic"]


@app.middleware("http")
async def correlation(request: Request, call_next):
    trace = str(uuid.uuid4())
    response = await call_next(request)
    response.headers["X-Request-ID"] = trace
    logging.getLogger("uvicorn.error").info(json.dumps({"trace": trace, "route": request.url.path, "status": response.status_code}))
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


@app.get("/api/v1/batches")
def batches():
    return query("SELECT id,finished,observations,silver_snapshot::text,gold_snapshot::text FROM serving.batch_run ORDER BY finished DESC LIMIT 50")


@app.get("/api/v1/indicators")
def indicators():
    return {"status": "UNKNOWN", "reason": "Station-specific thresholds and independently validated baselines are unavailable."}


if Path("/app/web/index.html").is_file():
    app.mount("/", StaticFiles(directory="/app/web", html=True), name="control-center")
