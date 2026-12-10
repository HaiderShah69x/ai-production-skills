## Verification Requirements

Test suites must exercise both failure and recovery paths:

1. **Multi-Process Concurrent Quota Test:** Spawn concurrent OS processes exceeding available quota; verify zero oversells, zero unhandled `500` crashes, and exact state conservation (`consumed + available == initial`).
2. **Oversized Payload & Streaming Ingress Test:** Verify both declared `Content-Length` overflows and unannounced chunked streams exceeding `MAX_INGRESS_BYTES` return bounded rejection (`413` / `4xx` non-`500`) without OOM or raw socket reset.
3. **Slow-Header & Slow-Body (Slowloris) Deadline Tests:**
   - **Stalled Read:** Partial headers or partial body halted past `TRANSPORT_READ_DEADLINE` must be closed promptly.
   - **Slow-Header Drip & Slow-Body Saturation:** Trickling bytes below `TRANSPORT_READ_DEADLINE` without completing headers or body within `ABSOLUTE_REQUEST_DEADLINE` must be terminated by the monotonic deadline.
   - **100% Pool Saturation Backpressure:** Under full pool saturation, excess requests fail fast within relative baseline bounds ($L_{\text{attack}} \le 4 \times L_0 + \text{grace}$) with bounded non-`500` status codes.
4. **Post-Attack Benign Recovery:** Immediately after saturation/Slowloris attacks terminate, normal requests must succeed with HTTP `200` and baseline latency ($\le 2 \times L_0$), proving zero file descriptor leaks or worker pool deadlocks.
