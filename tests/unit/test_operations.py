import json
import tempfile
import unittest
import uuid
from pathlib import Path
from threading import Event, Thread
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from backend.api import read_report
from batch.job_server import Handler, ThreadingHTTPServer


class OperationsTests(unittest.TestCase):
    def test_history_is_never_a_live_status(self):
        with tempfile.TemporaryDirectory() as root, patch("backend.api.Path", return_value=Path(root)):
            report = Path(root) / "experiments.json"

            def read():
                return read_report("experiments.json", "runs")

            self.assertEqual(read(), {"state": "unconfigured", "runs": []})
            for broken in (b"{", b'{"runs":null}', b" " * 1_048_577):
                report.write_bytes(broken)
                self.assertEqual(read(), {"state": "degraded", "runs": []})
            report.write_text(json.dumps({"runs": [{"id": "test"}], "state": "operational", "other": "ignore"}))
            self.assertEqual(read(), {"state": "archived", "runs": [{"id": "test"}], "checkedAt": None})

    def test_spark_handles_readiness_but_serializes_writes(self):
        started, release = Event(), Event()
        statuses = []

        def slow_job(*args, **kwargs):
            started.set()
            if not release.wait(10):
                raise TimeoutError("Mock submit timed out")

        with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server, \
                patch("batch.job_server.glob.glob", return_value=["test.jar"]), \
                patch("batch.job_server.os.access", return_value=True), \
                patch("batch.job_server.subprocess.run", side_effect=slow_job) as submit:
            base = "http://127.0.0.1:" + str(server.server_port)

            def request(path, body=None):
                try:
                    with urlopen(Request(base + path, data=body), timeout=8) as response:
                        return response.status
                except HTTPError as error:
                    error.close()
                    return error.code

            body = json.dumps({"run_id": str(uuid.uuid4())}).encode()
            server_thread = Thread(target=server.serve_forever, daemon=True)
            server_thread.start()
            client = Thread(target=lambda: statuses.append(request("/materialize", body)), daemon=True)
            client.start()
            try:
                self.assertTrue(started.wait(4))
                self.assertEqual(request("/ready"), 204)
                self.assertEqual(request("/materialize", b"{}"), 400)
                self.assertEqual(request("/materialize", body), 409)
            finally:
                release.set()
                client.join(9)
                server.shutdown()
                server_thread.join(4)
            self.assertEqual(statuses, [200])
            submit.assert_called_once()
