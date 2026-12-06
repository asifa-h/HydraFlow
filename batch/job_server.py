"""Internal job entry point. The caller can request only a fixed Spark job and UUID."""
import glob
import json
import subprocess
import uuid
from http.server import BaseHTTPRequestHandler, HTTPServer


class Handler(BaseHTTPRequestHandler):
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
        jars = ",".join(sorted(glob.glob("/hydra-jars/*.jar")))
        cmd = ["/opt/spark/bin/spark-submit", "--master", "local[2]", "--driver-memory", "640m",
               "--conf", "spark.ui.enabled=false", "--jars", jars, "/hydra/materialize.py", run]
        try:
            subprocess.run(cmd, check=True, timeout=900)
        except (subprocess.SubprocessError, OSError):
            return self.send_error(503, "Batch did not complete; see the batch service log")
        self.send_response(200)
        self.end_headers()
        self.wfile.write(json.dumps({"run_id": run, "status": "completed"}).encode())


if __name__ == "__main__":
    HTTPServer(("0.0.0.0", 8090), Handler).serve_forever()
