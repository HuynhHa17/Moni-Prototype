"""L28 · am_sink: writes down every notification the shadow Alertmanager sends.

RQ2 arm B ("complete Alertmanager", deploy/vm1-monitoring/alertmanager/baseline/) runs on
VM1 beside the real one and receives the same alerts from Prometheus. It must never page
anyone, so its only receiver is this sink: one JSON line per notification,
{"received_at": <epoch>, "arm": "B1"|"B2", "body": <Alertmanager webhook payload>}, appended to AM_SINK_FILE.
eval_rq2.py reads the file and counts what arm B really sent per benchmark trial.

Runs from the Engine image (same Python, same non-root user), never published on a host port.
"""

from __future__ import annotations

import json
import os
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

MAX_BODY = 1024 * 1024
DEFAULT_FILE = "/data/am-baseline.jsonl"
# L30: B1 posts to /b1, B2 to /b2; /oncall is the L28 path, which was B1.
ARMS = {"/b1": "B1", "/b2": "B2", "/oncall": "B1"}


def make_server(address: tuple[str, int], path: Path) -> ThreadingHTTPServer:
    lock = threading.Lock()
    path = Path(path)

    class Handler(BaseHTTPRequestHandler):
        def _reply(self, code: int) -> None:
            self.send_response(code)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def do_GET(self):  # noqa: N802
            self._reply(200 if self.path == "/health" else 404)

        def do_POST(self):  # noqa: N802
            try:
                size = int(self.headers.get("Content-Length", "0"))
            except ValueError:
                return self._reply(400)
            if size > MAX_BODY:
                return self._reply(413)
            raw = self.rfile.read(size)
            try:
                body = json.loads(raw)
            except ValueError:
                return self._reply(400)
            arm = ARMS.get(self.path.rstrip("/"), "B1")
            line = json.dumps({"received_at": time.time(), "arm": arm, "body": body}, ensure_ascii=False)
            with lock, path.open("a", encoding="utf-8") as fh:
                fh.write(line + "\n")
            self._reply(200)

        def log_message(self, fmt, *args):  # keep container logs quiet
            pass

    return ThreadingHTTPServer(address, Handler)


def main() -> None:
    port = int(os.environ.get("AM_SINK_PORT", "8080"))
    path = Path(os.environ.get("AM_SINK_FILE", DEFAULT_FILE))
    server = make_server(("", port), path)  # container network only; no host port in compose
    print(f"am_sink: ghi tin của Alertmanager đối chứng vào {path}", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
