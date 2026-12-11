"""P1 behavior gate: call_with_budget from reference/outbound-calls.md against a local misbehaving server."""
import pathlib, re
SKILL_DIR = pathlib.Path(__file__).resolve().parents[2]
def doc_code(rel, after=None):
    """Return the first ```python block in a doc (after a marker), so the test runs exactly what the doc shows."""
    text = (SKILL_DIR / rel).read_text(encoding="utf-8")
    if after: text = text[text.index(after):]
    return re.search(r"```python\n(.*?)```", text, re.S).group(1)

import json, socket, threading, time
import random, requests
hits = {}
def serve(conn, path):
    hits[path] = hits.get(path, 0) + 1
    try:
        if path == "/hang": time.sleep(30)
        elif path in ("/429", "/503"):
            conn.sendall(f"HTTP/1.1 {path[1:]} X\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".encode())
        elif path == "/trickle-body":
            conn.sendall(b"HTTP/1.1 200 OK\r\nContent-Length: 20\r\nConnection: close\r\n\r\n")
            for _ in range(20): time.sleep(0.4); conn.sendall(b"x")
        elif path == "/trickle-headers":
            for b in b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n": time.sleep(0.2); conn.sendall(bytes([b]))
        elif path == "/reset-body":
            conn.sendall(b"HTTP/1.1 200 OK\r\nContent-Length: 20\r\nConnection: close\r\n\r\nhello")
    except OSError: pass
    finally: conn.close()
def listener(s):
    while True:
        c, _ = s.accept()
        data = b""
        while b"\r\n\r\n" not in data: data += c.recv(4096)
        path = data.split(b" ")[1].decode()
        threading.Thread(target=serve, args=(c, path), daemon=True).start()
s = socket.socket(); s.bind(("127.0.0.1", 0)); s.listen(50)
port = s.getsockname()[1]
threading.Thread(target=listener, args=(s,), daemon=True).start()
exec(doc_code("reference/outbound-calls.md"))
opened_resps, closed_resps = [0], [0]
_orig_post = requests.post
def _tracked_post(*a, **kw):
    r = _orig_post(*a, **kw)
    opened_resps[0] += 1
    _orig_close = r.close
    def _close():
        closed_resps[0] += 1
        return _orig_close()
    r.close = _close
    return r
requests.post = _tracked_post
class Budget:
    def __init__(s, n): s.n = n
    def try_consume(s):
        if s.n <= 0: return False
        s.n -= 1; return True
for path in ["/hang", "/429", "/503", "/trickle-body", "/trickle-headers", "/reset-body"]:
    for label, budget in [("budget ok", Budget(10)), ("budget empty", Budget(0))]:
        t0 = time.monotonic(); DEADLINE = 2.0
        try:
            st, _ = call_with_budget(f"http://127.0.0.1:{port}{path}", payload={}, idempotency_key="k",
                                     deadline=time.monotonic() + DEADLINE, retry_budget=budget)
            out = f"returned {st}"
        except Exception as e: out = f"{type(e).__name__}: {e}"
        el = time.monotonic() - t0
        print(f"{path:17} {label:12} {out:55} {el:5.2f}s {'OVER DEADLINE' if el > DEADLINE + 0.2 else ''}")
        if path == "/reset-body":
            assert out.startswith("RuntimeError:"), f"Expected clean RuntimeError on /reset-body, got {out}"
            assert opened_resps[0] == closed_resps[0], f"Leaked responses: opened={opened_resps[0]} closed={closed_resps[0]}"
    print("  server hits so far:", hits.get(path))
# sanity: normal and gzip bodies still readable
import http.server, gzip
class H(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        self.rfile.read(int(self.headers["Content-Length"]))
        body = b'{"ok": true}'
        if self.path == "/gz": body = gzip.compress(body)
        self.send_response(200); self.send_header("Content-Length", str(len(body)))
        if self.path == "/gz": self.send_header("Content-Encoding", "gzip")
        self.end_headers(); self.wfile.write(body)
    def log_message(self, *a): pass
srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), H)
threading.Thread(target=srv.serve_forever, daemon=True).start()
for pth in ("/ok", "/gz"):
    st, body = call_with_budget(f"http://127.0.0.1:{srv.server_port}{pth}", payload={}, idempotency_key="k", deadline=time.monotonic()+2, retry_budget=Budget(1))
    print(pth, st, json.loads(body))
