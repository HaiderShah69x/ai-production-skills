# Platform Limits by Layer

Configure built-in limits at the outermost layer first (proxy, then app server, then framework) before writing custom code.

## Reverse Proxy: nginx

| Setting | Notes |
|---|---|
| `client_header_timeout` | Time allowed to receive the **whole** request header; `408` on expiry (default 60 s) |
| `client_body_timeout` | Time allowed **between two successive reads** of the body, not the whole body; `408` on expiry (default 60 s). A slow trickle can stay under it |
| `client_max_body_size` | Maximum request body size; `413` when exceeded (default `1m`; `0` disables the check) |
| `limit_conn` | Concurrent connection limit per key of a `limit_conn_zone` (per client IP when keyed by `$binary_remote_addr`) |
| `limit_req` | Request rate limit per key of a `limit_req_zone` |

### Behind a reverse proxy (nginx 1.28 / Ubuntu / WSL2 / Python 3.14)

- `client_header_timeout 4s;` *(measured)*: Total timer for the header block, not per-read. A 1 byte per 3 s header drip closed at `4.01 s`, confirmed in the nginx access log (`408`).
- `client_body_timeout 4s;` *(measured)*: Per-read timer, **not** a total body deadline. A 1 byte per 3 s body drip is **not** closed by nginx; it was closed at about `4 s` by the app's own deadline.
- `client_max_body_size 1m;` *(measured)*: Rejects declared and chunked bodies above the cap with `413` at the proxy before forwarding.
- `proxy_request_buffering off;` *(doc-only)*: Streams request bodies directly to the upstream app instead of buffering the full body in nginx first.
- **Spool cleanup** *(doc-only)*: Completed spool files must be cleaned up by the consumer (or by the endpoint after processing if there is no separate consumer).

## App Server: uvicorn

| Flag | Notes |
|---|---|
| `--limit-concurrency` | Maximum concurrent connections or tasks; excess requests get an immediate `503` (not queued). No default (unlimited) |
| `--backlog` | TCP accept queue size passed to `listen()`; OS-level, independent of `--limit-concurrency` (default 2048) |
| `--timeout-keep-alive` | Closes idle keep-alive connections after N seconds (default 5) |
| `--timeout-graceful-shutdown` | Seconds to wait for graceful shutdown before terminating requests (no default) |
| `--limit-max-requests` | Process exits after N requests; use with `--workers` or a process manager to contain slow leaks. Add `--limit-max-requests-jitter` so workers don't restart together |
| `--h11-max-incomplete-event-size` | Max bytes buffered for an incomplete event (e.g. headers), `h11` only (default 16384) |

## Framework: FastAPI

| Setting | Notes |
|---|---|
| `max_body_size` (FastAPI ≥ 0.164.0) | Bytes; set on `FastAPI()`, `APIRouter`, `include_router()` or a single route. Returns `413` if the response has not started; counts bytes for chunked bodies too. Default `None` = inherit; no limit anywhere = unlimited |
| `form_limits` (FastAPI ≥ 0.165.0) | `max_fields` (default 1000), `max_files` (default 1000), `max_part_size` (default 1 MiB); returns `400` |

Versions checked on 2026-12-10 by grepping the PyPI wheels: 0.163.0 has neither, 0.164.0 adds `max_body_size`, 0.165.0 adds `form_limits`.

## Security Advisory: Starlette CVE-2026-54283

- **Starlette CVE-2026-54283 (GHSA-82w8-qh3p-5jfq, CVSS 7.5):** `request.form()` enforced `max_fields`/`max_part_size` for `multipart/form-data` but silently ignored them for `application/x-www-form-urlencoded`. Affects Starlette 0.4.1 to 1.3.0; fixed in `1.3.1`.
- **Lesson:** Pin dependency versions and upgrade promptly when security advisories are published.

## Sources (checked 2026-12-10)

- nginx directives and defaults: `https://nginx.org/en/docs/http/ngx_http_core_module.html`
- nginx DDoS guide (`limit_conn`, `limit_req`, timeouts): `https://blog.nginx.org/blog/mitigating-ddos-attacks-with-nginx-and-nginx-plus`
- uvicorn flags and defaults: `https://raw.githubusercontent.com/encode/uvicorn/master/docs/settings.md`
- FastAPI limits: `https://fastapi.tiangolo.com/advanced/request-body-limits/` and `https://fastapi.tiangolo.com/release-notes/`
- Starlette advisory: `https://osv.dev/vulnerability/CVE-2026-54283`
