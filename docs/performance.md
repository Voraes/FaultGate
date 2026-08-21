# Performance

FaultGate includes microbenchmarks for routing, balancing, rate limiting, circuit state, event delivery, and the complete HTTP proxy path. Run them with:

```sh
make bench
```

## Reference measurement

These results are observations, not guarantees. They were recorded on 2026-08-21 with Go 1.26.6, darwin/arm64, an Apple M4 with 10 cores, and 24 GB RAM. No unrelated product comparison is implied.

Component benchmarks used `go test -bench=. -benchmem`. Balancer, token-bucket, and circuit benchmarks exercise concurrent callers.

| Benchmark | Time | Allocations |
| --- | ---: | ---: |
| Route match, last of 32 routes | 367.1 ns/op | 0 B/op, 0 allocs/op |
| Round robin, 8 upstreams | 261.3 ns/op | 0 B/op, 0 allocs/op |
| Smooth weighted round robin, 8 upstreams | 121.5 ns/op | 0 B/op, 0 allocs/op |
| Least connections, 8 upstreams | 107.2 ns/op | 0 B/op, 0 allocs/op |
| Token bucket | 118.2 ns/op | 0 B/op, 0 allocs/op |
| Closed circuit breaker | 136.2 ns/op | 0 B/op, 0 allocs/op |
| Bounded event pipeline | 55.88 ns/op | 0 B/op, 0 allocs/op |
| Event broadcast, 8 subscribers | 97.75 ns/op | 0 B/op, 0 allocs/op |
| Proxy end-to-end through `httptest` | 62.84 µs/op | 48,185 B/op, 173 allocs/op |

The standalone end-to-end environment uses ApacheBench 2.3, 100,000 requests, 64 concurrent keep-alive connections, a variable JSON response of approximately 98 bytes, one FaultGate process, and three local example upstreams using round robin. Faults, retries, shadowing, capture, and health checks are disabled; bounded observability remains active.

```sh
./benchmarks/run.sh
```

The same reference machine measured:

| Result | Observed value |
| --- | ---: |
| Requests | 100,000 complete, 0 failed |
| Throughput | 40,693 requests/sec |
| Mean request time | 1.573 ms |
| P50 / P95 / P99 | 1 ms / 3 ms / 5 ms |
| Maximum | 13 ms |

Run the environment on the target deployment hardware before making capacity decisions. CPU scheduling, kernel networking, TLS, logging, policies, payloads, and upstream behavior materially change results.

## Profiling

pprof is disabled by default. Enable it only on the loopback observability listener:

```yaml
observability:
  listen: 127.0.0.1:9090
  eventCapacity: 1000
  pprof: true
```

Capture and inspect profiles with standard Go tooling:

```sh
go tool pprof 'http://127.0.0.1:9090/debug/pprof/profile?seconds=30'
go tool pprof http://127.0.0.1:9090/debug/pprof/heap
```

The pprof routes are registered only when explicitly enabled and can never be configured on a non-loopback FaultGate observability listener.
