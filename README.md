# FaultGate

FaultGate is a programmable HTTP resilience proxy written in Go. It routes and protects traffic, injects controlled failures, mirrors requests to candidate backends, and captures reproducible calls without turning the primary path into a buffering pipeline.

## Quick start

```sh
go build -o bin/faultgate ./cmd/faultgate
go build -o bin/example-upstream ./cmd/example-upstream
```

Start three distinguishable local services:

```sh
./bin/example-upstream -listen :9001 -name payment-1
./bin/example-upstream -listen :9002 -name payment-2
./bin/example-upstream -listen :9003 -name payment-3
```

Then validate, run, and send traffic:

```sh
./bin/faultgate validate examples/basic.yaml
./bin/faultgate run examples/basic.yaml
curl -s http://127.0.0.1:8080/payments/orders
```

## Features

- Exact-path and segment-aware path-prefix matching, optionally constrained by HTTP method.
- Round robin, uniform random, least connections, and smooth weighted round robin.
- Request timeouts plus distinct connection and response-header timeouts.
- Fixed, exponential, and exponential-with-jitter retry backoff.
- Conservative retries for `GET`, `HEAD`, and `OPTIONS`; unsafe methods require explicit opt-in.
- Bounded body replay with a 1 MiB default and 64 MiB configuration ceiling.
- Concurrent per-upstream circuit breakers with closed, open, and bounded half-open states.
- Route token buckets with no per-request goroutines.
- Active health checks with transition thresholds and deterministic shutdown.
- Passive request, activity, result, latency, retry, and rejection counters.
- Streaming, cancellation propagation, connection pooling, structured logging, and graceful shutdown.
- Seeded latency, HTTP-error, and safe connection-like fault injection with method/path/header scoping.
- Percentage-sampled shadow traffic with bounded concurrency, timeout, body limits, and asynchronous comparisons.
- Bounded persistent request capture with sensitive-header redaction.
- Explicit CLI replay that refuses incomplete bodies and requires `--confirm`.

## Configuration

```yaml
server:
  listen: ":8080"
  shutdownTimeout: 10s
  logLevel: info

transport:
  connectTimeout: 2s
  responseHeaderTimeout: 5s

capture:
  enabled: true
  file: .faultgate-captures.json
  capacity: 1000
  maxBodyBytes: 65536
  redactHeaders: [X-Internal-Token]

routes:
  - name: payments
    match:
      pathPrefix: /payments
      methods: [GET, POST]
    rewrite:
      stripPrefix: /payments
    upstreams:
      - name: payment-1
        url: http://127.0.0.1:9001
        weight: 2
      - name: payment-2
        url: http://127.0.0.1:9002
        weight: 1
    loadBalancing:
      strategy: weighted-round-robin
    timeout:
      request: 2s
    retry:
      attempts: 3 # maximum total attempts, including the first
      backoff: exponential-jitter
      initialDelay: 50ms
      maxDelay: 500ms
      jitter: 0.2
      retryUnsafe: false
      maxBodyBytes: 1048576
    circuitBreaker:
      failureThreshold: 5
      openDuration: 30s
      halfOpenProbeLimit: 1
    rateLimit:
      requests: 100
      window: 1s
      burst: 20
    healthCheck:
      path: /health
      interval: 5s
      timeout: 1s
      healthyThreshold: 2
      unhealthyThreshold: 3
    # Faults are never active unless a probability is greater than zero.
    fault:
      seed: 42
      match:
        methods: [GET]
        pathPrefix: /payments/test
        header: {name: X-Fault-Test, value: enabled}
      latency: {probability: 0.10, delay: 500ms}
      error: {probability: 0.05, status: 503}
      connection: {probability: 0.01}
    shadow:
      url: http://127.0.0.1:9004
      percentage: 10
      concurrencyLimit: 10
      timeout: 1s
      maxBodyBytes: 1048576
      compareHeaders: [Content-Type]
```

Configuration parsing rejects unknown fields and invalid policy combinations before opening a socket. Routes are evaluated in order and the first match wins. Prefix matching respects segment boundaries, so `/api` does not match `/apix`. Prefix stripping preserves encoded path semantics and upstream base paths.

## Retries and timeouts

`attempts` includes the initial request and is capped at 10. Retries may select a different eligible backend and occur only for transport failures and 5xx responses. A route timeout covers backend selection, backoff, upstream work, and response streaming. Connection and response-header timeouts remain separate transport controls.

Retries do not consume additional rate-limit tokens. By default only `GET`, `HEAD`, and `OPTIONS` are retryable. Set `retryUnsafe: true` only when duplicate side effects are acceptable.

Bodies are replayed only when they fit within `maxBodyBytes`. An oversized or otherwise non-replayable body is forwarded exactly once; FaultGate never retries it with an empty body. Final responses remain streamed and are not buffered.

## Circuit breakers, health, and rate limits

Each upstream has its own circuit breaker. Connection errors, timeouts, and 5xx responses count as failures; 4xx responses do not. After the consecutive-failure threshold, the backend is excluded until `openDuration` elapses. Half-open probes are bounded to prevent a recovery thundering herd.

Health and circuit state are separate. Health answers “can this backend respond?” from active probes; a circuit answers “should recent request failures temporarily stop traffic?” A backend must pass both gates before selection.

The token bucket runs once per incoming request, before body buffering or upstream work. `burst` is its capacity and `requests / window` is its refill rate. Rejections return `429` with `Retry-After`.

## Fault injection

Fault injection is opt-in and prominently logged as active at startup. Rules can be restricted by method, path prefix, and one exact header match. A seed makes sequential decisions reproducible in tests. Injected latency respects request cancellation and route timeouts. Injected errors and connection-like `502` failures happen before backend selection, so they do not poison circuit-breaker statistics.

Connection-like faults are represented as explicit proxy-level `502` responses with `X-FaultGate-Fault`; FaultGate does not corrupt HTTP frames or abruptly hijack sockets.

## Shadow traffic

The primary response is always authoritative. Sampled copies use a separate client, timeout, connection pool, and non-blocking concurrency slot. Saturated or oversized shadow work is dropped rather than delaying primary traffic. Shadow requests carry a random per-dispatcher marker and are never shadowed again by their origin, preventing self-recursion without trusting a client-supplied boolean header.

Status, latency, selected headers, and bounded response hashes are compared asynchronously. A matching hash is byte-level evidence only, not semantic equivalence. Request credentials are forwarded to the explicitly configured shadow target, so that target must be trusted.

## Capture and replay

Captures are kept in a bounded in-memory ring and coalesced to a mode-`0600` JSON file by one background writer. `Authorization`, `Cookie`, `Set-Cookie`, and `X-API-Key` are redacted by default; configured names add to that list. Bodies exceeding the capture limit are marked incomplete rather than truncated deceptively.

Replay requires a destination and explicit acknowledgement:

```sh
faultgate replay --to http://127.0.0.1:8080 --confirm examples/resilience-lab.yaml <request-id>
```

Redacted headers are omitted, hop-by-hop headers are stripped, redirects are not followed, and requests with incomplete bodies are refused. Replaying mutating methods can repeat side effects; `--confirm` is intentional, not ceremonial.

## Request lifecycle

```text
Route match ── no match ──► 404
    │
Rate limiter ── rejected ──► 429
    │
Request timeout context
    │
Fault injection ── injected error ──► configured status
    │
Bounded body preparation
    │
Health + circuit gate ── none eligible ──► 503
    │
Load balancer + URL rewrite
    │
Bounded asynchronous shadow copy
    │
Attempt ── transport/5xx ──► bounded backoff + retry
    │
Stream authoritative response
```

## Development

```sh
make check
```

This runs unit/integration tests, the race detector, `go vet`, and build validation. Tests use local `httptest` servers and need no internet after dependencies are downloaded.

The repository currently stops at Phase 3. The live dashboard, streaming observability UI, Prometheus exposition, performance hardening, fuzzing, and release packaging are later phases and are not represented as finished features.

## Security

FaultGate is a reverse proxy to statically configured HTTP(S) upstreams, not an unrestricted forward proxy. See [SECURITY.md](SECURITY.md).

## License

[MIT](LICENSE)
