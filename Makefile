BINARY := go-resilient-reverse-proxy
CONFIG ?= config.example.json

.PHONY: all build run test race bench vet cover clean

all: vet race build

build:
	go build -o bin/$(BINARY) ./cmd/proxy

run: build
	./bin/$(BINARY) -config $(CONFIG)

test:
	go test ./...

race:
	go test -race -count=1 ./...

bench:
	go test -run='^$$' -bench=. -benchmem ./...

vet:
	go vet ./...

cover:
	go test -coverprofile=coverage.out ./...
	go tool cover -html=coverage.out -o coverage.html

clean:
	rm -rf bin coverage.out coverage.html
