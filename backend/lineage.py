"""Fixed private Marquez endpoint. Only expose job identities and dataset edges."""
import json
from urllib.error import HTTPError
from urllib.request import urlopen


def status():
    url = "http://marquez:5000/api/v1/namespaces/hydraflow/jobs?limit=100"
    try:
        with urlopen(url, timeout=4) as response:
            jobs = json.load(response)["jobs"]
        rows = []
        for job in jobs:
            run = job.get("latestRun") or {}
            row = {"name":job["name"], "run":run.get("id"), "state":run.get("state"),
                   "started":run.get("startedAt"), "ended":run.get("endedAt")}
            for direction in ("inputs","outputs"):
                row[direction] = [{"namespace":d["namespace"],"name":d["name"]} for d in job.get(direction, [])]
            rows.append(row)
        return {"state":"operational" if rows else "unconfigured","jobs":rows}
    except HTTPError as exc:
        state = {401:"authentication required",403:"authentication required",404:"unconfigured"}.get(exc.code,"degraded")
    except (ValueError, KeyError, TypeError, TimeoutError):
        state = "degraded"
    except OSError:
        state = "stopped"
    return {"state":state,"jobs":[]}


def verify():
    info = status()
    jobs = {r["name"]:r for r in info["jobs"]}
    for name in ("hydraflow_materialize","hydraflow_materialize.archive_to_lakehouse_and_serving"):
        if name not in jobs or jobs[name]["state"] != "COMPLETED":
            raise RuntimeError("No complete Airflow execution for "+name)
    edges = set()
    for job in jobs.values():
        if job["state"] == "COMPLETED":
            for source in job["inputs"]:
                for target in job["outputs"]:
                    edges.add((source["namespace"],source["name"],target["namespace"],target["name"]))
    for a,b in [("bronze/validated_log","silver/measurements"), ("silver/measurements","gold/daily")]:
        if ("s3://hydraflow","warehouse/"+a,"s3://hydraflow","warehouse/"+b) not in edges:
            raise RuntimeError("No completed transition to "+b)
    publications = [r for r in jobs.values() if r["name"].endswith(".publish") and r["state"]=="COMPLETED"
                    and any(d["name"]=="hydraflow.serving.batch_run" for d in r["outputs"])]
    if not publications:
        raise RuntimeError("No completed publication")
    print(json.dumps({"jobs":len(jobs),"edges":len(edges),"publication":publications[0]["run"]}))


if __name__=="__main__":
    verify()
