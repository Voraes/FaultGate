# Contributing

Contributions are welcome through focused issues and pull requests.

Before opening a pull request, run:

```sh
gofmt -w .
go test ./...
go test -race ./...
go vet ./...
go build ./...
```

For changes to parsers, routing, header handling, capture serialization, or concurrency-sensitive components, also run:

```sh
make fuzz-smoke
make bench
```

Keep changes idiomatic and bounded. New goroutines need an explicit owner and termination condition; request-derived work must preserve context cancellation. New configuration fields require defaults, validation, documentation, and tests.
