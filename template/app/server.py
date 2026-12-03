"""HPC Art web server. Standard library only.

  python3 server.py --port 8080 --scope cluster --window 24 --refresh 30
  python3 server.py --port 8080 --mock          # no Slurm needed

Routes (all relative, so it works behind OnDemand's /rnode/<host>/<port>/ proxy):
  /                 the art
  /api/snapshot     latest cached snapshot JSON
  /api/health       {"ok": true, "age_s": ...}
"""

import argparse
import json
import os
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import collector

HERE = os.path.dirname(os.path.abspath(__file__))
STATIC = os.path.join(HERE, "static")

STATE = {"snapshot": None, "lock": threading.Lock(), "args": None, "error": None}


def refresher():
    a = STATE["args"]
    while True:
        t0 = time.time()
        try:
            snap = (collector.mock_snapshot(a.window, a.scope) if a.mock
                    else collector.collect(a.window, a.scope))
            with STATE["lock"]:
                STATE["snapshot"] = snap
                STATE["error"] = None
        except Exception as exc:  # keep serving the last good snapshot
            with STATE["lock"]:
                STATE["error"] = str(exc)
            sys.stderr.write(f"[server] collect failed: {exc}\n")
        time.sleep(max(a.refresh - (time.time() - t0), 5))


class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        sys.stderr.write("[http] " + fmt % args + "\n")

    def _send(self, code, body, ctype):
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        path = self.path.split("?", 1)[0]
        if path in ("/", "/index.html"):
            with open(os.path.join(STATIC, "index.html"), "rb") as fh:
                return self._send(200, fh.read(), "text/html; charset=utf-8")
        if path == "/api/snapshot":
            with STATE["lock"]:
                snap, err = STATE["snapshot"], STATE["error"]
            if snap is None:
                return self._send(503, json.dumps({"error": err or "warming up"}).encode(), "application/json")
            return self._send(200, json.dumps(snap).encode(), "application/json")
        if path == "/api/health":
            with STATE["lock"]:
                age = time.time() - STATE["snapshot"]["generated_at"] if STATE["snapshot"] else None
            return self._send(200, json.dumps({"ok": True, "age_s": age}).encode(), "application/json")
        return self._send(404, b"not found", "text/plain")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=int(os.environ.get("PORT", 8080)))
    ap.add_argument("--host", default="0.0.0.0")
    ap.add_argument("--scope", choices=["cluster", "me"], default="cluster")
    ap.add_argument("--window", type=int, default=24, help="hours of sacct history")
    ap.add_argument("--refresh", type=int, default=30, help="seconds between Slurm polls")
    ap.add_argument("--mock", action="store_true")
    STATE["args"] = ap.parse_args()

    threading.Thread(target=refresher, daemon=True).start()
    srv = ThreadingHTTPServer((STATE["args"].host, STATE["args"].port), Handler)
    sys.stderr.write(f"[server] HPC Art listening on {STATE['args'].host}:{STATE['args'].port}\n")
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
