"""demo/live/compare.py against stub engines that answer as Prometheus' HTTP API does."""
import contextlib
import http.server
import io
import json
import os
import sys
import tempfile
import threading
import time
import unittest
import urllib.parse
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "../demo/live"))
import compare  # noqa: E402

INSTANT = {"promql": "sum(m)", "interval_ms": 30_000}
RANGE = {"promql": "avg(m)", "interval_ms": 30_000, "range": {"step_ms": 15_000, "span_ms": 60_000}}
VM_ONLY = {"promql": "only_vm(m)", "interval_ms": 30_000, "engines": ["victoriametrics"]}


@contextlib.contextmanager
def engine(value):
    """A stub engine answering `value`: its base URL and the (path, parameters) it was asked."""
    asked = []

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            url = urllib.parse.urlparse(self.path)
            params = {k: v[0] for k, v in urllib.parse.parse_qs(url.query).items()}
            asked.append((url.path, params))
            if url.path.endswith("query_range"):
                series = {"metric": {}, "values": [[float(params["end"]), str(value)]]}
            else:
                series = {"metric": {}, "value": [float(params["time"]), str(value)]}
            body = json.dumps({"data": {"result": [series]}}).encode()
            self.send_response(200)
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        yield f"http://127.0.0.1:{server.server_port}", asked
    finally:
        server.shutdown()
        server.server_close()


class LiveCompare(unittest.TestCase):
    def compare(self, queries):
        """compare.py's printed table over stubs, and what each stub was asked."""
        with engine(110) as (asap, asap_asked), engine(100) as (vm, vm_asked), \
                engine(100) as (exact, _), tempfile.NamedTemporaryFile("w", suffix=".json") as file:
            json.dump({"queries": queries}, file)
            file.flush()
            argv = ["compare.py", "--asap", asap, "--vm", vm, "--exact", exact, "--queries", file.name]
            out = io.StringIO()
            with mock.patch.object(sys, "argv", argv), contextlib.redirect_stdout(out):
                compare.main()
        return out.getvalue(), asap_asked, vm_asked

    def test_an_instant_query_is_asked_at_its_interval_grid(self):
        out, asked, _ = self.compare([INSTANT])
        [(path, params)] = asked
        self.assertEqual(path, "/api/v1/query")
        self.assertEqual(float(params["time"]) % 30, 0)
        # Recent enough for ASAP, which keeps an instant query's results for 60 s.
        self.assertLess(time.time() - float(params["time"]), 45)
        self.assertRegex(out, r"asap .* 10\.0000%\s+0\.0%\s+100\.0%")
        self.assertRegex(out, r"victoriametrics .* 0\.0000%\s+100\.0%\s+100\.0%")

    def test_a_range_query_is_asked_over_its_span_at_its_step(self):
        _, asked, _ = self.compare([RANGE])
        [(path, params)] = asked
        self.assertEqual(path, "/api/v1/query_range")
        self.assertEqual(float(params["end"]) - float(params["start"]), 60)
        self.assertEqual(float(params["step"]), 15)
        self.assertEqual(float(params["end"]) % 15, 0)

    def test_a_query_is_asked_only_of_the_engines_that_run_it(self):
        _, asap_asked, vm_asked = self.compare([VM_ONLY])
        self.assertEqual((len(asap_asked), len(vm_asked)), (0, 1))


if __name__ == "__main__":
    unittest.main()
