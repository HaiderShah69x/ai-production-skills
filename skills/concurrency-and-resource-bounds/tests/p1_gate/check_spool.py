"""P1 behavior gate: read_bounded_stream from SKILL.md (spool, 413, cleanup, RAM)."""
import pathlib, re
SKILL_DIR = pathlib.Path(__file__).resolve().parents[2]
def doc_code(rel, after=None):
    """Return the first ```python block in a doc (after a marker), so the test runs exactly what the doc shows."""
    text = (SKILL_DIR / rel).read_text(encoding="utf-8")
    if after: text = text[text.index(after):]
    return re.search(r"```python\n(.*?)```", text, re.S).group(1)

import os, tempfile, tracemalloc, time
SPOOL_DIR = tempfile.mkdtemp()
DEFAULT_MAX_INGRESS_BYTES = 50*1024*1024; DEFAULT_STREAM_CHUNK_BYTES = 64*1024
os.environ.pop("MAX_INGRESS_BYTES", None); os.environ.pop("STREAM_CHUNK_BYTES", None)
DRAIN_MAX_BYTES = 1024*1024; DRAIN_MAX_SECONDS = 1.0
class HttpError(Exception):
    def __init__(s, code, msg, headers=None): super().__init__(code); s.code=code
class Stream:
    def __init__(s, total, fail_at=None): s.total=total; s.sent=0; s.fail_at=fail_at
    def iter_frames(s, max_bytes):
        while s.sent < s.total:
            if s.fail_at and s.sent >= s.fail_at: raise ConnectionResetError
            n=min(max_bytes, s.total-s.sent); s.sent+=n; yield b"x"*n
drained=[0]
STREAM_CHUNK_BYTES = DEFAULT_STREAM_CHUNK_BYTES
def drain_within_budget(stream, mb, ms):
    end=time.monotonic()+ms; n=0
    for f in stream.iter_frames(STREAM_CHUNK_BYTES):
        n+=len(f)
        if n>=mb or time.monotonic()>=end: break
    drained[0]=n
exec(doc_code("SKILL.md", "### Canonical Pattern"))
def case(name, fn):
    tracemalloc.start(); tracemalloc.reset_peak()
    try: r = fn(); out=f"ok size={os.path.getsize(r)}"
    except HttpError as e: out=f"HttpError {e.code}"
    except Exception as e: out=type(e).__name__
    peak=tracemalloc.get_traced_memory()[1]; tracemalloc.stop()
    print(f"{name}: {out} | files left={os.listdir(SPOOL_DIR)} | peak py RAM={peak/1024:.0f} KiB")
    for f in os.listdir(SPOOL_DIR): os.unlink(os.path.join(SPOOL_DIR,f))
    return out
case("under cap 40MB", lambda: read_bounded_stream(Stream(40*2**20)))
case("declared CL 60MB", lambda: read_bounded_stream(Stream(60*2**20), "62914560"))
case("chunked 200MB no CL", lambda: read_bounded_stream(Stream(200*2**20)))
print("  drained bytes after cap:", drained[0])
case("client reset at 10MB", lambda: read_bounded_stream(Stream(40*2**20, fail_at=10*2**20)))
case("lying CL=10 then 60MB", lambda: read_bounded_stream(Stream(60*2**20), "10"))
case("bad CL 'abc'", lambda: read_bounded_stream(Stream(10), "abc"))
case("negative CL", lambda: read_bounded_stream(Stream(10), "-5"))
assert case("unicode superscript CL '²'", lambda: read_bounded_stream(Stream(10), "²")) == "HttpError 400"
assert case("unicode arabic CL '١٢'", lambda: read_bounded_stream(Stream(10), "١٢")) == "HttpError 400"
