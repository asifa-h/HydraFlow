"""Summarize only evidence produced by run-load.ps1. Exclude credentials and ledgers."""
import json
import re
import sys
from pathlib import Path


def summarize(folder):
    result = {}
    for key in ("stream", "final", "rebalance", "minio-offline", "minio-online", "postgres-offline", "postgres-online"):
        path = folder / (key + ".json")
        if path.is_file():
            result[key] = json.loads(path.read_text())
    stream = result["stream"]
    stream.pop("samples", None)
    units = {"B":1, "KiB":1024, "MiB":1024**2, "GiB":1024**3}
    peaks = {}
    for line in (folder / "stats.txt").read_text().splitlines():
        _, name, cpu, memory = line.split("|")
        service = name.removeprefix(stream["experiment"]+"-").removesuffix("-1")
        if service not in {"probe", "taskmanager", "jobmanager", "kafka"}:
            continue
        match = re.fullmatch(r"([0-9.]+)([A-Za-z]+)", memory.split()[0])
        peak = peaks.setdefault(service, dict(cpu_pct=0, mib=0, samples=0))
        peak["samples"] += 1
        peak["cpu_pct"] = max(peak["cpu_pct"], float(cpu.rstrip("%")))
        peak["mib"] = max(peak["mib"], round(float(match[1])*units[match[2]]/1024**2, 2))
    result["sampled_peaks"] = peaks
    result["status"] = "passed" if (stream["status"] == "passed" and result.get("final", {}).get("status") == "passed"
                                      and "rebalance" in result and peaks) else "incomplete"
    (folder / "report.json").write_text(json.dumps(result, indent=2))
    print(folder.name, result["status"], peaks)


if __name__ == "__main__":
    summarize(Path(sys.argv[1]))
