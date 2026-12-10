# P1 behavior gate

Each script pulls the code block straight out of the doc it tests, so the docs and these checks cannot drift apart silently. Run from anywhere:

```bash
python tests/p1_gate/check_spool.py          # read_bounded_stream (SKILL.md)
python tests/p1_gate/check_outbound.py       # call_with_budget (needs: pip install requests); ~40 s
python tests/p1_gate/check_cancellation.py   # handle_upload (Python 3.11+)
```

Expected results (Python 3.13, requests 2.34.2, urllib3 2.8.0, 2026-12-10):

- **check_spool**: under cap returns a spool file; declared or streamed overflow gives `HttpError 413` with no file left; client reset leaves no file; bad or negative `Content-Length` gives `400`; peak Python RAM stays around 200 KiB for a 200 MB upload.
- **check_outbound**: hang, 429 and 503 all stop within the 2 s deadline; body trickle stops at 2 s. **Header trickle still runs about 7.6 s (OVER DEADLINE).** That is the known `requests` limit documented in `reference/outbound-calls.md`, not a pass.
- **check_cancellation**: matches the table in `reference/cancellation-shutdown.md`.

These checks cover the doc examples only. They do not test a real service; use `scripts/bounds_probe.py` for that.
