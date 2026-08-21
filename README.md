# FaultGate

[![CI](https://github.com/Voraes/FaultGate/actions/workflows/ci.yml/badge.svg)](https://github.com/Voraes/FaultGate/actions/workflows/ci.yml)
[![Go 1.26+](https://img.shields.io/badge/Go-1.26%2B-00ADD8?logo=go&logoColor=white)](https://go.dev/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

FaultGate is a programmable HTTP resilience proxy for controlled development and staging environments. It can balance and protect traffic, inject deliberate failures, mirror requests to a candidate backend, and capture calls for explicit replay—all while keeping the primary response streamed and authoritative.

> [!IMPORTANT]
> Fault injection, shadowing, capture, and replay can change system behavior or expose sensitive traffic. They are disabled unless configured. Use them only against systems you are authorized to test.

## What it does

| Capability | Behavior |
| --- | --- |
| Routing | Exact or segment-aware prefix matching, method filters, and prefix rewriting |
| Load balancing | Round robin, random, least connections, and smooth weighted round robin |
| Resilience | Request/connect/header timeouts, bounded retries, circuit breakers, rate limits, and active health checks |
| Fault injection | Seedable latency, HTTP errors, and safe connection-like failures scoped by method, path, or header |
| Shadow traffic | Percentage sampling with isolated timeouts, connection pools, concurrency, and body limits |
| Capture and replay | Bounded persistent captures, default secret redaction, and confirmation-gated CLI replay |
| Live observability | Embedded dashboard, bounded event streaming, request flows, and Prometheus metrics |

## Quick start

Requirements: Go 1.26 or newer and `curl`.

Build the proxy and example backend:

```sh
mkdir -p bin
go build -o bin/faultgate ./cmd/faultgate
go build -o bin/example-upstream ./cmd/example-upstream
```

In three terminals, start the example backends:

```sh
./bin/example-upstream -listen :9001 -name payment-1
./bin/example-upstream -listen :9002 -name payment-2
./bin/example-upstream -listen :9003 -name payment-3
```

In a fourth terminal, validate and start FaultGate:

```sh
./bin/faultgate validate examples/basic.yaml
./bin/faultgate run examples/basic.yaml
```

Open the live dashboard at [http://127.0.0.1:9090](http://127.0.0.1:9090). Prometheus-format metrics are available at [http://127.0.0.1:9090/metrics](http://127.0.0.1:9090/metrics).

Send several requests to see weighted routing in action:

```sh
for i in 1 2 3 4 5 6; do
  curl -s http://127.0.0.1:8080/payments/orders
done
```

FaultGate strips `/payments` before forwarding, so each backend receives `/orders`.

## Demo

The polished [one-minute demo](docs/demo.md) shows balanced traffic, health removal, retries, an opening circuit, deterministic injected latency, and primary-versus-shadow comparisons in the dashboard.

## CLI

```text
faultgate run <config.yaml>
faultgate validate <config.yaml>
faultgate replay --to <base-url> --confirm <config.yaml> <request-id>
faultgate version
faultgate help
```

Always run `validate` before deploying a configuration. Parsing is strict: unknown fields, invalid URLs, unsafe limits, duplicate names, and incompatible policy values fail before the proxy opens a listening socket.

## Configuration

The following example shows all major capabilities together. For a safer starting point, use [`examples/basic.yaml`](examples/basic.yaml). For a fault/shadow/capture lab, use [`examples/resilience-lab.yaml`](examples/resilience-lab.yaml).

```yaml
server:
  listen: ":8080"
  shutdownTimeout: 10s
  logLevel: info

transport:
  connectTimeout: 2s
  responseHeaderTimeout: 5s

observability:
  listen: 127.0.0.1:9090
  eventCapacity: 1000
  pprof: false

capture:
  enabled: true
  file: .faultgate-captures.json
  capacity: 500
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
      attempts: 3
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

    # Faults remain inactive when every probability is zero.
    fault:
      seed: 42
      match:
        methods: [GET]
        pathPrefix: /payments/chaos
        header:
          name: X-Fault-Test
          value: enabled
      latency:
        probability: 0.10
        delay: 500ms
      error:
        probability: 0.05
        status: 503
      connection:
        probability: 0.01

    shadow:
      url: http://127.0.0.1:9004
      percentage: 10
      concurrencyLimit: 10
      timeout: 1s
      maxBodyBytes: 1048576
      compareHeaders: [Content-Type]
```

Routes are evaluated in order; the first match wins. Prefixes are segment-aware, so `/api` matches `/api/orders` but not `/apix`. Rewriting preserves encoded paths, queries, and any base path configured on the selected upstream.

### Important defaults and limits

| Setting | Default | Limit or meaning |
| --- | ---: | --- |
| `retry.attempts` | `1` | Maximum `10`; includes the first attempt |
| `retry.maxBodyBytes` | `1048576` | Maximum 64 MiB |
| `shadow.percentage` | `100` when shadow is configured | Greater than `0`, at most `100` |
| `shadow.concurrencyLimit` | `10` | Maximum `1000`; excess work is dropped |
| `shadow.timeout` | `1s` | Independent from the primary request |
| `shadow.maxBodyBytes` | `1048576` | Maximum 16 MiB |
| `capture.capacity` | `1000` | Maximum `10000`, subject to aggregate memory limits |
| `capture.maxBodyBytes` | `65536` | Maximum 1 MiB per record |
| `observability.listen` | `127.0.0.1:9090` | Must use loopback; cannot be configured as a public listener |
| `observability.eventCapacity` | `1000` | Between `100` and `10000`; oldest events are overwritten |
| `observability.pprof` | `false` | Registers standard Go profiles only on the loopback administrative listener |

The default capture redaction list is `Authorization`, `Cookie`, `Set-Cookie`, `X-API-Key`, and FaultGate's internal shadow marker. Entries in `redactHeaders` are added to—not substituted for—these defaults.

## How a request flows

```text
Client
  │
  ▼
Route match ─────────────── no match ──► 404
  │
  ▼
Token bucket ────────────── rejected ──► 429
  │
  ▼
Request timeout + fault policy ────────► injected response
  │
  ▼
Bounded body preparation
  ├────────► bounded asynchronous shadow copy ──► shadow target
  │
  ▼
Health + circuit eligibility ── none ──► 503
  │
  ▼
Load balancer + URL rewrite
  │
  ▼
Attempt ── transport error / 5xx ──────► bounded backoff + retry
  │
  ▼
Stream authoritative response ────────► capture bounded metadata
```

Retries, shadowing, and capture share a bounded preparation step, but the authoritative response is never buffered. Client cancellation and route deadlines propagate through injected latency, retry backoff, backend requests, and response streaming.

## Live dashboard and metrics

The dashboard is compiled into the Go binary and requires no Node.js process or external service at runtime. It provides:

- Requests/sec, active requests, P50/P95/P99 latency, error rate, retries, and rate-limit totals.
- Per-route and per-upstream health, circuit state, active work, request distribution, and recent P95 latency.
- Bounded live request flows showing backend selection, attempts, retry backoff, injected faults, shadow work, and completion.
- Recent circuit transitions and primary-versus-shadow comparisons. Body hashes indicate byte equality only—not semantic equivalence.

Updates use Server-Sent Events because the browser only consumes state. Slow clients drop intermediate notifications and refresh from the authoritative snapshot; they never block proxy traffic. Recent events, subscribers, and latency samples are bounded.

The administrative listener accepts only loopback addresses. Its endpoints are:

| Endpoint | Purpose |
| --- | --- |
| `/` | Embedded live dashboard |
| `/api/snapshot` | Current bounded JSON snapshot |
| `/api/events` | Server-Sent Events update stream |
| `/metrics` | Prometheus text exposition |

Prometheus labels contain only configured route, upstream, and circuit-state values. Request IDs, paths, headers, and other high-cardinality values are never metric labels.

## Resilience behavior

### Retries and timeouts

`retry.attempts` is the maximum total attempt count, not the number of retries. Retries can select a different eligible backend and happen only for transport failures or `5xx` responses.

By default, only `GET`, `HEAD`, and `OPTIONS` are retryable. `retryUnsafe: true` permits retries for mutating methods and should be enabled only when duplicate side effects are acceptable. Bodies are replayed only when fully read within `retry.maxBodyBytes`; otherwise the original stream is forwarded exactly once.

The route timeout covers fault latency, body preparation, backend selection, retry backoff, upstream work, and response streaming. Connect and response-header timeouts remain independent transport controls.

### Circuit breakers and health

Each upstream owns an independent circuit breaker. Transport errors, timeouts, and `5xx` responses count as failures; `4xx` responses do not. Once the consecutive-failure threshold is reached, the upstream is excluded until `openDuration` passes. Half-open probes are explicitly bounded.

Active health and circuit state are separate signals. An upstream must be healthy and circuit-eligible before the load balancer can select it. Intentional FaultGate failures happen before backend selection and therefore do not contaminate upstream circuit statistics.

### Rate limiting

Each configured route owns a token bucket. `burst` is its capacity and `requests / window` is its refill rate. A client request consumes at most one token even when retried. Rejections return `429 Too Many Requests` with `Retry-After: 1`.

## Resilience testing

### Fault injection

Fault injection is opt-in and logged as `FAULT INJECTION ACTIVE` at startup. A rule can match methods, a segment-aware path prefix, and one exact header value. A non-zero seed makes the decision sequence reproducible, which is useful for tests.

Injected latency respects cancellation and route deadlines. HTTP errors return the configured `4xx` or `5xx` status. Connection-like failures return an explicit `502` with `X-FaultGate-Fault`; FaultGate never emits malformed frames or abruptly hijacks the client socket.

For a deliberate lab request using the included resilience configuration:

```sh
curl -i \
  -H 'X-Fault-Test: enabled' \
  http://127.0.0.1:8080/payments/chaos
```

### Shadow traffic

The primary response is always authoritative. A sampled copy uses a separate HTTP client, timeout, pool, and non-blocking concurrency slot. Saturated queues and oversized or incomplete bodies are dropped instead of delaying primary traffic. Failures never alter the primary response.

FaultGate compares the primary and shadow status, latency, selected headers, and SHA-256 response-body hash asynchronously. Response bodies are not retained for comparison. A random per-dispatcher marker prevents a shadow request from recursively shadowing itself.

Shadow requests contain the original request headers—including credentials not removed by normal HTTP proxy rules. Configure only a trusted, authorized shadow destination.

### Capture and replay

Capture uses a bounded in-memory ring and one coalescing background writer. Snapshots are written through a temporary file and atomically renamed to a mode-`0600` JSON file. Bodies over the configured limit and headers over the internal bound are marked incomplete instead of being deceptively truncated.

Each JSON record includes its replay ID, timestamp, method, path, query, redacted headers, optional body, selected upstream, response status, latency, retry count, and whether a fault was injected. Inspect the configured capture file to obtain an ID.

Replay requires both an explicit destination and acknowledgement:

```sh
./bin/faultgate replay \
  --to http://127.0.0.1:8080 \
  --confirm \
  examples/resilience-lab.yaml \
  <request-id>
```

FaultGate refuses records with incomplete bodies or headers. It omits redacted values, removes hop-by-hop and internal headers, does not follow redirects, caps displayed response bodies at 1 MiB, and adds `X-FaultGate-Replay` to the outgoing request.

> [!WARNING]
> Replaying `POST`, `PUT`, `PATCH`, or `DELETE` can repeat side effects. `--confirm` acknowledges that risk; it does not make the destination safe.

## Performance and profiling

FaultGate includes allocation-reporting benchmarks for routing, all stateful balancing algorithms, token buckets, circuits, event broadcasting, and the complete proxy path. A reproducible ApacheBench environment exercises 100,000 requests through three local upstreams.

```sh
make bench
./benchmarks/run.sh
```

Measured results, full methodology, limitations, and opt-in CPU/heap profiling instructions are in [`docs/performance.md`](docs/performance.md). pprof is disabled by default and is registered only on the validated loopback observability listener.

## Architecture

The request path keeps policy decisions explicit: route and rate checks, timeout/fault handling, bounded body preparation, health/circuit eligibility, balancing, retries, and streamed response delivery. Shadowing, capture, and observability consume bounded copies or immutable events and cannot control the authoritative path.

See [`docs/architecture.md`](docs/architecture.md) for the component and synchronization model and [`docs/security-review.md`](docs/security-review.md) for the HTTP, data, concurrency, and resource-ownership review.

## Docker and releases

Build the minimal, non-root image locally:

```sh
docker build -t faultgate:local .
docker run --rm \
  -p 8080:8080 \
  -v "$PWD/config.yaml:/config.yaml:ro" \
  faultgate:local run /config.yaml
```

The dashboard remains loopback-only inside the container. If remote operator access is required, use an authenticated tunnel or sidecar in the same network namespace rather than rebinding FaultGate publicly.

GoReleaser configuration prepares `linux` and `darwin` archives for amd64/arm64 plus `windows/amd64`, checksums, documentation, and examples. Tag-triggered GitHub releases are created as drafts for maintainer review; this repository does not claim that a release has already been published.

## Development

Run the complete local verification suite:

```sh
make check
```

This runs unit and integration tests, the race detector, `go vet`, and build validation. Tests use local `httptest` servers and require no internet after modules are downloaded.

Useful individual targets:

```sh
make test
make race
make vet
make build
make fuzz-smoke
make bench
```

The architecture and synchronization model are described in [`docs/architecture.md`](docs/architecture.md). Contributions are welcome; see [`CONTRIBUTING.md`](CONTRIBUTING.md).

## Security

FaultGate is a reverse proxy for statically configured HTTP(S) upstreams, not an unrestricted forward proxy. Review [`SECURITY.md`](SECURITY.md) and the completed [`security and resource review`](docs/security-review.md) before enabling faults, shadow traffic, capture, replay, or profiling.

## License

FaultGate is available under the [MIT License](LICENSE).
