.PHONY: build test race vet check

build:
	go build ./...

test:
	go test ./...

race:
	go test -race ./...

vet:
	go vet ./...

check: test race vet build
