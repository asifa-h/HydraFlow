"""Emit only executed dbt-Trino models. Skip tests, skipped nodes and documentation generation."""
import json
import subprocess
import sys
import uuid
from pathlib import Path
from urllib.request import Request, urlopen

TARGET = Path("/project/target")


def send(run, name, state, when, inputs, outputs):
    event = {"eventType":state,"eventTime":when,
             "job":{"namespace":"hydraflow","name":name},"run":{"runId":run},
             "producer":"https://hydraflow.local/dbt-artifacts",
             "schemaURL":"https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent",
             "inputs":inputs,"outputs":outputs}
    req = Request("http://marquez:5000/api/v1/lineage",data=json.dumps(event).encode(),
                  headers={"Content-Type":"application/json"})
    with urlopen(req,timeout=15) as response:
        print(run,name,state,response.status)


def dataset(node):
    table = node.get("alias") or node.get("identifier") or node["name"]
    if node["database"] != "hydro" or node["schema"] not in ("silver","marts"):
        raise ValueError("Unknown warehouse location")
    if node["schema"] == "silver":
        return {"namespace":"s3://hydraflow","name":"warehouse/silver/"+table}
    return {"namespace":"trino://trino:8080","name":"hydro.marts."+table}


def publish():
    data = json.loads((TARGET/"run_results.json").read_text())
    manifest = json.loads((TARGET/"manifest.json").read_text())
    invocation = data["metadata"]["invocation_id"]
    if (invocation != manifest["metadata"]["invocation_id"] or manifest["metadata"]["adapter_type"] != "trino"
            or data["args"]["which"] not in ("build","run")):
        raise ValueError("Expected matching dbt-Trino execution artifacts")
    catalog = {**manifest["sources"],**manifest["nodes"]}
    count = 0
    for result in data["results"]:
        name = result["unique_id"]
        if not name.startswith("model.") or result["status"] not in ("success","error"):
            continue
        timing = next((step for step in result["timing"] if step["name"]=="execute"), None)
        if not timing or not timing.get("completed_at"):
            continue
        node = catalog[name]
        if node["config"]["materialized"] == "ephemeral":
            continue
        run = str(uuid.uuid5(uuid.UUID(invocation),name))
        inputs = [dataset(catalog[key]) for key in node["depends_on"]["nodes"]]
        success = result["status"]=="success"
        send(run,"dbt."+name,"START",timing["started_at"],inputs,[])
        send(run,"dbt."+name,"COMPLETE" if success else "FAIL",timing["completed_at"],inputs,
             [dataset(node)] if success else [])
        count += 1
    if not count:
        raise RuntimeError("No executed models")


if __name__ == "__main__":
    if sys.argv[1:] == ["build"]:
        before = (TARGET/"run_results.json").stat().st_mtime_ns if (TARGET/"run_results.json").exists() else None
        code = subprocess.run(["dbt","build"]).returncode
        if (TARGET/"run_results.json").is_file() and (TARGET/"run_results.json").stat().st_mtime_ns != before:
            publish()
        elif not code:
            raise RuntimeError("No new results")
        sys.exit(code)
    elif sys.argv[1:] == ["artifacts"]:
        publish()
    else:
        raise ValueError("Use build or artifacts")
