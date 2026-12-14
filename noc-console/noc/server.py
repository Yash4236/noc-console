"""Console + JSON API (standard library only, no login).

    python -m noc.server            # builds out/ from data/ if it is missing, then serves http://localhost:8000

Endpoints (all JSON documents have the top-level field "handover_ref"):
    /api/health  /api/summary  /api/incidents  /api/sleeping  /api/heatmap  /api/timeseries  /api/cells/<cell_id>
"""
import argparse
import json
import mimetypes
import os
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

from . import config as C

WEB_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "web")
DOCS = ("summary", "incidents", "sleeping", "heatmap", "timeseries")


class Store:
    """Loads the pipeline outputs and reloads a file when it changes on disk."""

    def __init__(self, out_dir):
        self.out = out_dir
        self._cache = {}

    def get(self, name):
        path = os.path.join(self.out, f"{name}.json")
        try:
            m = os.path.getmtime(path)
        except OSError:
            return None
        hit = self._cache.get(name)
        if not hit or hit[0] != m:
            with open(path) as f:
                self._cache[name] = hit = (m, json.load(f))
        return hit[1]


def make_handler(store):
    class H(BaseHTTPRequestHandler):
        server_version = "noc-console/1.0"

        def log_message(self, fmt, *args):
            if os.environ.get("NOC_QUIET") != "1":
                sys.stderr.write("%s %s\n" % (self.address_string(), fmt % args))

        def send_doc(self, doc, status=200):
            doc = {"handover_ref": C.HANDOVER_REF, **{k: v for k, v in doc.items() if k != "handover_ref"}}
            body = json.dumps(doc, separators=(",", ":")).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            path = urlparse(self.path).path
            if path.startswith("/api/"):
                return self.api(path[5:].strip("/"))
            return self.static(path)

        def api(self, route):
            if route == "health":
                ready = all(store.get(n) is not None for n in DOCS)
                return self.send_doc({"status": "ok" if ready else "no-data", "ready": ready})
            if route in DOCS:
                doc = store.get(route)
                if doc is None:
                    return self.send_doc({"error": "no data yet - run: python -m noc.pipeline"}, 503)
                return self.send_doc(doc)
            if route.startswith("cells/"):
                cid = route[6:]
                heat, inc, sl = store.get("heatmap"), store.get("incidents"), store.get("sleeping")
                if heat is None:
                    return self.send_doc({"error": "no data yet - run: python -m noc.pipeline"}, 503)
                cell = next((c for c in heat["cells"] if c["id"] == cid), None)
                if cell is None:
                    return self.send_doc({"error": f"unknown cell {cid}"}, 404)
                return self.send_doc({
                    "cell": cell, "start_utc": heat["start_utc"], "step_sec": heat["step_sec"],
                    "incidents": [i for i in inc["incidents"] if cid in i["cells"]],
                    "sleeping": next((s for s in sl["suspects"] if s["cell_id"] == cid), None)})
            return self.send_doc({"error": "not found"}, 404)

        def static(self, path):
            rel = "index.html" if path in ("/", "") else path.lstrip("/")
            full = os.path.normpath(os.path.join(WEB_DIR, rel))
            if not full.startswith(WEB_DIR) or not os.path.isfile(full):
                return self.send_doc({"error": "not found"}, 404)
            with open(full, "rb") as f:
                body = f.read()
            self.send_response(200)
            self.send_header("Content-Type", mimetypes.guess_type(full)[0] or "application/octet-stream")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    return H


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=8000)
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--out", default="out")
    ap.add_argument("--data", default="data")
    ap.add_argument("--workers", type=int, default=4)
    ap.add_argument("--rebuild", action="store_true", help="re-run the pipeline even if out/ exists")
    a = ap.parse_args()
    if a.rebuild or not os.path.exists(os.path.join(a.out, "summary.json")):
        from .pipeline import main as run_pipeline
        print("building outputs from", a.data, "...")
        run_pipeline(["--kpi", f"{a.data}/kpi_5min.csv", "--cells", f"{a.data}/cells.csv",
                      "--maintenance", f"{a.data}/maintenance.csv", "--out", a.out, "--workers", str(a.workers)])
    srv = ThreadingHTTPServer((a.host, a.port), make_handler(Store(a.out)))
    print(f"\nconsole: http://{a.host}:{a.port}/   (Ctrl+C to stop)")
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
