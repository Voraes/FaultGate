# One-minute demo

This flow exercises routing, health, circuits, retries, fault injection, shadowing, and the live dashboard without editing configuration while FaultGate is running.

Build the binaries:

```sh
mkdir -p bin
go build -o bin/faultgate ./cmd/faultgate
go build -o bin/example-upstream ./cmd/example-upstream
```

Start four terminals for the three primary backends and one shadow backend:

```sh
./bin/example-upstream -listen :9001 -name payment-1
./bin/example-upstream -listen :9002 -name payment-2
./bin/example-upstream -listen :9003 -name payment-3 -fail-after 12
./bin/example-upstream -listen :9004 -name payment-next
```

Start FaultGate and open `http://127.0.0.1:9090`:

```sh
./bin/faultgate run examples/demo.yaml
```

Run the sequence below while recording the dashboard:

```sh
# Balanced primary traffic plus shadow comparisons.
for request_number in $(seq 1 18); do curl -s http://127.0.0.1:8080/payments/orders >/dev/null; done

# Stop payment-2 with Ctrl-C, wait one second, then send more traffic.
# Health changes to UNHEALTHY; payment-3 begins returning 503 and its circuit opens.
for request_number in $(seq 1 30); do curl -s http://127.0.0.1:8080/payments/orders >/dev/null; done

# Show a deterministic 500 ms injected delay in the live request flow.
curl -s -H 'X-Fault-Test: enabled' http://127.0.0.1:8080/payments/chaos >/dev/null
```

The primary responses remain authoritative throughout. A differing body hash only means byte-level inequality; it is not a semantic comparison.
