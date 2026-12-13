"""Internal job entry point. The caller can request only a fixed Spark job and UUID."""
import glob
import os
import json
import subprocess
import uuid
from threading import Lock
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

running = Lock()


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path != "/ready":
            return self.send_error(404)
        ready = all(glob.glob("/hydra-jars/"+pattern) for pattern in
                    ("iceberg-spark-runtime-*.jar","hadoop-aws-*.jar","postgresql-*.jar","aws-java-sdk-bundle-*.jar"))
        self.send_response(204 if ready and os.access("/opt/spark/bin/spark-submit",os.X_OK) else 503)
        self.end_headers()

    def do_POST(self):
        if self.path != "/materialize":
            return self.send_error(404)
        try:
            size = int(self.headers.get("Content-Length", "0"))
            if not 1 <= size <= 256:
                raise ValueError("Invalid body size")
            run = str(uuid.UUID(json.loads(self.rfile.read(size))["run_id"]))
        except (KeyError, TypeError, ValueError):
            return self.send_error(400, "A run_id UUID is required")
        paths = sorted(glob.glob("/hydra-jars/*.jar"))
        listener = []
        if os.getenv("HYDRA_LINEAGE") == "1":
            paths.append("/listener/openlineage-spark_2.12-1.27.0.jar")
            listener.extend(["--driver-java-options","--add-opens=java.base/java.security=ALL-UNNAMED"])
            for option in ("spark.extraListeners=io.openlineage.spark.agent.OpenLineageSparkListener",
                           "spark.openlineage.namespace=hydraflow",
                           "spark.openlineage.transport.type=http",
                           "spark.openlineage.transport.url=http://marquez:5000",
                           "spark.openlineage.transport.endpoint=/api/v1/lineage",
                           "spark.openlineage.parentJobNamespace=hydraflow",
                           "spark.openlineage.parentJobName=hydraflow_materialize.publish",
                           "spark.openlineage.parentRunId="+run):
                listener.extend(["--conf",option])
        jars = ",".join(paths)
        cmd = ["/opt/spark/bin/spark-submit", "--master", "local[2]", "--driver-memory", "640m",
               "--conf", "spark.ui.enabled=false", *listener, "--jars", jars, "/hydra/materialize.py", run]
        if not running.acquire(blocking=False):
            return self.send_error(409, "A materialization is already in progress")
        try:
            subprocess.run(cmd, check=True, timeout=900)
        except (subprocess.SubprocessError, OSError):
            return self.send_error(503, "Batch did not complete. See the batch service log")
        finally:
            running.release()
        self.send_response(200)
        self.end_headers()
        self.wfile.write(json.dumps({"run_id": run, "status": "completed"}).encode())


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", 8090), Handler).serve_forever()
