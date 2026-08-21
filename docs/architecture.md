# Architecture

FaultGate's request path is explicit:

```text
Client ──► HTTP Server ──► Route Match ──► Token Bucket ──► Timeout Context ──► Fault Engine
                                             │
                                  bounded body preparation
                                             │
                                  Health + Circuit Gate
                                             │
                                      Load Balancer ◄──┐
                                             │         │
                                           Attempt ────┘ retry/backoff
                                             │
                                   Backend A / B / C
                                             │
                      bounded capture ◄──────┴──────► bounded shadow worker
                                             │
                                      observation events
                                             │
                         bounded ring ──► JSON / SSE / Prometheus / dashboard
```

Configuration is parsed strictly and validated before sockets are opened. The routing layer owns immutable policies, balancers own selection state, and upstreams own atomic health/activity/metric state plus an independent circuit gate.

`httputil.ReverseProxy` retains HTTP-specific forwarding behavior. FaultGate's retrying `RoundTripper` chooses an eligible backend for each attempt, while the authoritative response remains streamed by the standard proxy. One shared `http.Transport` provides connection reuse and distinct connect/response-header deadlines. Client cancellation and the route timeout flow into every attempt and backoff timer.

The token bucket runs once per client request, so retries do not consume extra tokens. Active health checks alter only health; request outcomes alter only circuit state. A backend must pass both gates before a balancer reserves its active-request slot.

Fault decisions happen before circuit/backend selection. Therefore deliberate test failures never count as upstream failures. Shadow requests are detached from the client request only after their data has been bounded and a concurrency slot acquired; they remain owned by the server lifecycle and cannot delay the primary response.

Request bodies are copied only when a retry is possible and only to the configured bound. If a body exceeds the limit, the consumed prefix is reattached to the original stream and the request becomes single-attempt. Retry responses are drained only to a small bound before closing; the final response is never buffered.

Metrics contain no arbitrary paths, IDs, or headers. Health targets own ticker goroutines. Shadow work uses a non-blocking semaphore, so its goroutine count cannot exceed the configured concurrency. Capture persistence owns one coalescing writer regardless of request volume. All workers join during shutdown.

The observability hub receives immutable facts after pipeline decisions. It stores a bounded recent-event ring, fixed temporal rate buckets, and a capped set of non-blocking SSE subscribers. Dashboard state is rebuilt from authoritative atomic route/upstream snapshots plus bounded latency samples. Observability is never consulted by routing, retries, health, circuits, faults, or shadow decisions.

The administrative server binds only to a validated loopback address. Static HTML, CSS, and JavaScript are embedded into the Go binary; runtime use does not require Node.js. Security headers prohibit third-party scripts, framing, referrers, and cross-origin connections.

Standard pprof handlers are registered on that same loopback server only when `observability.pprof` is explicitly enabled. No profiling routes exist on the public proxy listener.

Capture adds metadata synchronously to a bounded ring, while disk persistence occurs off-path. The writer snapshots the ring into a temporary mode-`0600` file and atomically renames it. Replay is a separate CLI path requiring explicit confirmation and a user-selected HTTP(S) destination.

## Synchronization

- Round robin uses an atomic sequence number.
- Random selection uses reservoir sampling across eligible backends.
- Least connections serializes select-and-reserve while using atomic activity counters.
- Smooth weighted round robin guards its current-weight vector with a mutex and clears stale credit while a backend is ineligible.
- Circuit breakers use a mutex-protected state machine and bounded half-open probe count.
- Token buckets refill lazily under a mutex and create no timers or goroutines.
- Seeded fault RNG state is mutex-protected; probability boundaries avoid unnecessary draws.
- Shadow comparisons and capture records use bounded rings and drop/coalesce backpressure rather than blocking proxy traffic.
- Live events use a bounded ring; rates use fixed second buckets; slow SSE subscribers drop notifications and resynchronize from snapshots.

Every upstream must be both actively healthy and circuit-eligible. When no upstream passes both gates, the request receives `503`.
