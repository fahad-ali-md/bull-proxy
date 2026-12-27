#!/usr/bin/env python3
"""Routing overhead and failover time of the release binary against local mocks.
Run from backend/: python3 bench/routing.py  (needs oha and ~/rust-go-proxy-bench/mockbin)."""
import http.client, json, os, statistics as st, subprocess, tempfile, threading, time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

class Limited(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    def do_POST(self):
        self.rfile.read(int(self.headers["Content-Length"]))
        b = b'{"error":{"message":"rate limit"}}'
        self.send_response(429); self.send_header("Retry-After", "600")
        self.send_header("Content-Length", str(len(b))); self.end_headers(); self.wfile.write(b)
    def log_message(self, *a): pass

threading.Thread(target=ThreadingHTTPServer(("127.0.0.1", 9100), Limited).serve_forever, daemon=True).start()
data = tempfile.mkdtemp()
mock = subprocess.Popen([os.path.expanduser("~/rust-go-proxy-bench/mockbin")])
gw = subprocess.Popen(["./target/release/bullproxy"], env={**os.environ, "BULLPROXY_DATA": data, "PORT": "20197"},
                      stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
time.sleep(1.5)
try:
    admin, key = (open(f"{data}/{n}.key").read().strip() for n in ("admin", "api"))
    def post(port, path, body, token):
        c = http.client.HTTPConnection("127.0.0.1", port)
        c.request("POST", path, json.dumps(body, separators=(",", ":")), {"Authorization": f"Bearer {token}", "Content-Type": "application/json"})
        r = c.getresponse(); r.read(); c.close()
        return r.status
    for pid, port in (("good", 9000), ("bad", 9100)):
        assert post(20197, "/admin/providers", {"id": pid, "url": f"http://127.0.0.1:{port}/v1/chat/completions"}, admin) == 200
        assert post(20197, "/admin/connections", {"provider": pid, "api_key": "test-key", "name": pid}, admin) < 300
    def combo(name, models):
        assert post(20197, "/admin/combos", {"name": name, "models": models}, admin) == 200
    def chat(model, port=20197, token=key):
        t = time.perf_counter()
        s = post(port, "/v1/chat/completions", {"model": model, "messages": [{"role": "user", "content": "hi"}]}, token)
        assert s == 200, (model, s)
        return (time.perf_counter() - t) * 1000
    def row(label, xs):
        xs = sorted(xs)
        print(f"{label:42} median {st.median(xs):6.2f} ms   p95 {xs[int(len(xs) * .95)]:6.2f} ms   n={len(xs)}")

    chat("good/upstream-model")
    row("direct to mock, no router", [chat("upstream-model", 9000, "test-key") for _ in range(300)])
    row("router, first choice works", [chat("good/upstream-model") for _ in range(300)])
    cold = []
    for i in range(200):
        combo(f"cold{i}", [f"bad/m{i}", "good/upstream-model"])
        cold.append(chat(f"cold{i}"))
    row("router, first choice 429, then fallback", cold)
    row("router, first choice cooling, skipped", [chat("cold0") for _ in range(300)])

    print()
    for label, url, model, token in (("direct to mock", "http://127.0.0.1:9000", "upstream-model", "test-key"),
                                     ("router", "http://127.0.0.1:20197", "good/upstream-model", key),
                                     ("router, cooled first choice", "http://127.0.0.1:20197", "cold0", key)):
        for c in (10, 100):
            runs = []
            for _ in range(5):
                out = json.loads(subprocess.check_output([
                    "oha", "-z", "4s", "-c", str(c), "--no-tui", "--output-format", "json", "-m", "POST",
                    "-H", f"Authorization: Bearer {token}", "-H", "Content-Type: application/json",
                    "-d", json.dumps({"model": model, "messages": [{"role": "user", "content": "hi"}]}, separators=(",", ":")),
                    url + "/v1/chat/completions"]))
                bad = {k: v for k, v in out["statusCodeDistribution"].items() if k != "200"}
                runs.append((out["summary"]["requestsPerSec"], out["latencyPercentiles"]["p99"] * 1000, bad))
            rss = int(subprocess.check_output(["ps", "-o", "rss=", "-p", str(gw.pid)])) / 1024
            rps = [r[0] for r in runs]
            print(f"{label:28} c={c:<4} {st.median(rps):7.0f} req/s ({min(rps):.0f}-{max(rps):.0f})  "
                  f"p99 {st.median(r[1] for r in runs):6.2f} ms  non-200: {[r[2] for r in runs if r[2]] or 0}"
                  + ("" if "mock" in label else f"  router RSS {rss:.0f} MB"))
finally:
    gw.kill(); mock.kill()
