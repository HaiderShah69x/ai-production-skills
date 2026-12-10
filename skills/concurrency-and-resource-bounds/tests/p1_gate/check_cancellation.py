"""P1 behavior gate: handle_upload from reference/cancellation-shutdown.md (cancel, timeout, child error). Python 3.11+."""
import pathlib, re
SKILL_DIR = pathlib.Path(__file__).resolve().parents[2]
def doc_code(rel, after=None):
    """Return the first ```python block in a doc (after a marker), so the test runs exactly what the doc shows."""
    text = (SKILL_DIR / rel).read_text(encoding="utf-8")
    if after: text = text[text.index(after):]
    return re.search(r"```python\n(.*?)```", text, re.S).group(1)

import asyncio, os, tempfile, gc
TIMEOUT = 0.5
MODE = None
async def stream_to_spool(spool):
    spool.write(b"partial"); spool.flush()
    if MODE == "error": raise ValueError("child failed")
    await asyncio.sleep(5 if MODE != "ok" else 0)
exec(doc_code("reference/cancellation-shutdown.md").replace("asyncio.timeout(10.0)", "asyncio.timeout(TIMEOUT)"))
released = []
async def release_fn(rid):
    await asyncio.sleep(0.2); released.append(rid)
async def run(mode, cancel_after=None, cancel_twice=False):
    global MODE; MODE = mode; released.clear()
    d = tempfile.mkdtemp(); p = os.path.join(d, "spool")
    t = asyncio.create_task(handle_upload(p, "r1", release_fn))
    if cancel_after is not None:
        await asyncio.sleep(cancel_after); t.cancel()
        if cancel_twice: await asyncio.sleep(0.05); t.cancel()
    try: await t; out = "completed"
    except BaseException as e: out = type(e).__name__ + (f"{[type(x).__name__ for x in e.exceptions]}" if hasattr(e,"exceptions") else "")
    await asyncio.sleep(0.5)
    print(f"{mode:8} cancel={cancel_after} twice={cancel_twice}: {out:32} spool_exists={os.path.exists(p)} released={released}")
async def main():
    await run("ok")
    await run("slow", cancel_after=0.1)
    await run("slow")            # timeout
    await run("error")
    await run("slow", cancel_after=0.1, cancel_twice=True)
asyncio.run(main())
