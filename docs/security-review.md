# Security and resource review

This review records the Phase 5 threat and lifecycle pass. It complements the operator guidance in [`SECURITY.md`](../SECURITY.md).

## Network and HTTP boundaries

| Area | Control |
| --- | --- |
| Open proxy / SSRF | Primary, health, and shadow destinations come only from validated static HTTP(S) configuration. Incoming requests cannot select a host. Redirects are not followed by health, shadow, or replay clients. |
| Header injection | Go's HTTP parser validates network headers. Configured header names must be HTTP tokens. Standard reverse-proxy handling removes hop-by-hop headers; shadow and replay paths also remove `Connection`-nominated headers. |
| Request smuggling | FaultGate relies on `net/http` framing validation and does not forward conflicting raw framing. It never manually constructs chunk boundaries or protocol-corrupting faults. |
| Path confusion | Matching is segment-aware and operates on the decoded path. Requests containing dot segments, backslashes, NUL/control characters, or non-absolute paths are rejected before routing. Encoded-path rewriting remains paired with `RawPath`. |
| Dashboard exposure | The administrative listener validates loopback-only binding. It has read-only dashboard, snapshot, SSE, metrics, and optional pprof routes; no remote fault or replay controls. |
| Metrics cardinality | Labels contain only configured route names, upstream names, and finite circuit states. Request IDs, paths, headers, and query strings are excluded. |

## Data and replay boundaries

| Area | Control |
| --- | --- |
| Body exhaustion | Retry, shadow, capture, response hashing, replay output, and stored-file reads have explicit size ceilings. Oversized retry bodies are forwarded once rather than replayed partially. |
| Credential leakage | Capture redacts common credential headers by default and adds configured names. Capture files use mode `0600`; symbolic-link stores are rejected. |
| Capture persistence | One coalescing writer uses an exclusive unpredictable temporary file, `fsync`, close, and atomic rename. Failed temporaries are removed. |
| Replay safety | Replay requires `--confirm` and an explicit HTTP(S) destination, refuses incomplete records, removes redacted/hop-by-hop/internal headers, does not follow redirects, and caps displayed output. Mutating calls can still repeat side effects. |
| Shadow abuse | Sampling, body size, timeout, and a non-blocking semaphore bound shadow work. The primary response is authoritative. A random marker prevents self-recursion. Credentials can still reach the configured shadow target, which must be trusted. |

## Resource ownership

| Resource | Owner and termination |
| --- | --- |
| Proxy server | Signal-derived context; graceful shutdown has a configured deadline, then closes the listener. |
| Primary transport | Handler; idle connections close after health, shadow, and capture workers join. |
| Health workers | One per configured upstream; owned by the health manager and stopped by context cancellation plus `WaitGroup`. Tickers are stopped. |
| Shadow workers | Concurrency semaphore plus lifecycle context; dispatch drops under saturation and `Close` waits for accepted work. |
| Capture writer | Single coalescing goroutine; channel closure causes a final persistence pass and `Close` waits for completion. |
| SSE subscribers | Maximum 32, each with a bounded channel. Disconnect cancellation unregisters it; slow clients drop notifications. |
| Event history and rates | Fixed-capacity ring plus 60 fixed second buckets. No per-request observability goroutine. |
| Retry timers and request contexts | Synchronous attempt loop; every timer is stopped and all backoff/upstream work observes request cancellation. |
| Response bodies | Retry bodies are drained only to a small ceiling; every upstream, health, shadow, replay, and benchmark response body has an explicit close path. |

## Residual operator responsibilities

- Terminate public TLS and apply network-level request/body limits appropriate to the deployment.
- Treat configuration, capture directories, shadow targets, and replay targets as trusted operator inputs.
- Keep the loopback dashboard local or place an authenticated, authorized tunnel in front of it.
- Validate capacity and security assumptions on the real workload and operating system.
