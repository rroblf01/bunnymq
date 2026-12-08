BINARY := bunnymq
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS := -s -w -X main.version=$(VERSION)
GOFLAGS := -trimpath
IMAGE ?= ghcr.io/rroblf01/bunnymq
TAG ?= dev

.PHONY: all build run test race fuzz vet fmt image compose compat bench perf clean

all: build

build:
	CGO_ENABLED=0 go build $(GOFLAGS) -ldflags '$(LDFLAGS)' -o bin/$(BINARY) ./cmd/bunnymq

run:
	go run ./cmd/bunnymq serve --config config.example.json

test:
	go test ./...

race:
	go test -race ./...

fuzz:
	go test -run '^$$' -fuzz=FuzzDecode -fuzztime=20s ./internal/amqp

vet:
	go vet ./...

fmt:
	gofmt -w $$(find . -name '*.go' -not -path './.git/*')

image:
	docker build --build-arg VERSION=$(VERSION) -t $(IMAGE):$(TAG) .

compose:
	docker compose up --build

compat:
	docker compose -f test/compat/compose.yaml up --build --abort-on-container-exit

bench:
	go run ./bench -url amqp://guest:guest@localhost:5672/

perf:
	test/perf/run.sh

clean:
	rm -rf bin dist coverage.out
