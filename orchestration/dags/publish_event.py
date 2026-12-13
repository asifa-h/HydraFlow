"""Submit lineage for the HTTP publication boundary, outside Spark's SQL listener."""
import json
from datetime import datetime, timezone
from urllib.request import Request, urlopen


def emit(identity, state, parent=None, when=None):
    producer = "https://hydraflow.local/orchestration/materialize"
    job = {"namespace":"hydraflow", "name":"hydraflow_materialize.publish"}
    facets = {}
    if parent:
        namespace, name, run = parent.split("/")
        facets["parent"] = {"_producer": producer,
            "_schemaURL": "https://openlineage.io/spec/facets/1-0-1/ParentRunFacet.json#/$defs/ParentRunFacet",
            "job":{"namespace":namespace,"name":name},"run":{"runId":run}}
    event = {"eventType":state, "eventTime":when or datetime.now(timezone.utc).isoformat(),
             "job":job, "run":{"runId":identity,"facets":facets},
             "producer":producer, "schemaURL":"https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent",
             "inputs":[], "outputs":[]}
    if state == "COMPLETE":
        event["inputs"] = [{"namespace":"s3://hydraflow","name":"warehouse/silver/measurements"},
                           {"namespace":"s3://hydraflow","name":"warehouse/gold/daily"}]
        event["outputs"] = [{"namespace":"postgres://postgres:5432","name":"hydraflow.serving.batch_run"}]
    request = Request("http://marquez:5000/api/v1/lineage", data=json.dumps(event).encode(),
                      headers={"Content-Type":"application/json"})
    with urlopen(request,timeout=10) as response:
        return response.status
