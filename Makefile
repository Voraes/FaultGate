.PHONY: build test race vet bench fuzz-smoke check

build:
	go build ./...

test:
	go test ./...

race:
	go test -race ./...

vet:
	go vet ./...

bench:
	go test -run='^$$' -bench=. -benchmem ./internal/balancer ./internal/circuitbreaker ./internal/observe ./internal/ratelimit ./internal/routing ./internal/proxy

fuzz-smoke:
	go test ./internal/config -run='^$$' -fuzz=FuzzParseConfiguration -fuzztime=2s
	go test ./internal/routing -run='^$$' -fuzz=FuzzPathPrefixMatching -fuzztime=2s
	go test ./internal/routing -run='^$$' -fuzz=FuzzRouteMatchAndRewrite -fuzztime=2s
	go test ./internal/shadow -run='^$$' -fuzz=FuzzRemoveHopHeaders -fuzztime=2s
	go test ./internal/capture -run='^$$' -fuzz=FuzzRecordSerialization -fuzztime=2s

check: test race vet build
