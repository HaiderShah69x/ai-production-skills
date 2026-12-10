# Platform Limits by Layer

Configure built-in limits at the outermost layer first (proxy, then app server, then framework) before writing custom code.

## Reverse Proxy: nginx

| Setting | Notes |
|---|---|
| `client_header_timeout` | Timeout for reading client request headers |
| `client_body_timeout` | Timeout for reading client request body (default 60 s) |
| `client_max_body_size` | Maximum allowed size of the client request body |
| `limit_conn` | Per-IP concurrent connection limit |
| `limit_req` | Request rate limit |

## App Server: uvicorn

| Flag | Notes |
|---|---|
| `--limit-concurrency` | Maximum concurrent connections; returns `503` when exceeded |
| `--backlog` | Maximum number of connections to hold in backlog |
| `--timeout-keep-alive` | Keep-alive timeout |
| `--timeout-graceful-shutdown` | Maximum time to wait for in-flight requests on shutdown |
| `--limit-max-requests` | Recycles a worker after N requests; contains slow leaks |
| `--h11-max-incomplete-event-size` | Header buffer cap (default 16 KiB) |

## Framework: FastAPI

| Setting | Notes |
|---|---|
| `max_body_size` | Returns `413`; also works for chunked bodies |
| `form_limits` | `max_fields`, `max_files`, `max_part_size`; returns `400` |

Note: The FastAPI version that introduced `max_body_size` is not verified here — check the installed version's documentation.

## Security Advisory: Starlette CVE-2026-54283

- **Starlette CVE-2026-54283:** Form limits were silently ignored for `urlencoded` bodies until Starlette `1.3.1`.
- **Lesson:** Pin dependency versions and upgrade promptly when security advisories are published.

## Sources

- `https://raw.githubusercontent.com/encode/uvicorn/master/docs/settings.md`
- `https://osv.dev/vulnerability/CVE-2026-54283`
- `https://blog.nginx.org/blog/mitigating-ddos-attacks-with-nginx-and-nginx-plus`
