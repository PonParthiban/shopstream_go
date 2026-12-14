.PHONY: run run-notifier build build-notifier test test-race test-integration vet fmt check tidy clean db-up db-down kafka-up kafka-down stack-up stack-down migrate-up migrate-down

BINARY_NAME := shopstream-api
NOTIFIER_BINARY_NAME := shopstream-notifier
COMPOSE := docker compose -p shopstream

run:
	go run ./cmd/api

run-notifier:
	go run ./cmd/notifier

build:
	go build -o bin/$(BINARY_NAME) ./cmd/api

build-notifier:
	go build -o bin/$(NOTIFIER_BINARY_NAME) ./cmd/notifier

test:
	go test -v ./...

test-race:
	go test -count=1 -race -v ./...

test-integration:
	INTEGRATION_TESTS=true go test -p 1 -count=1 -race -v ./...

db-up:
	$(COMPOSE) up -d --wait shopstream-postgres

db-down:
	$(COMPOSE) stop shopstream-postgres

kafka-up:
	$(COMPOSE) up -d --wait shopstream-redpanda shopstream-redpanda-console

kafka-down:
	$(COMPOSE) stop shopstream-redpanda shopstream-redpanda-console

stack-up:
	$(COMPOSE) up -d --wait shopstream-postgres shopstream-redpanda shopstream-redpanda-console

stack-down:
	$(COMPOSE) down

migrate-up:
	$(COMPOSE) --profile tools run --rm shopstream-migrate up

migrate-down:
	$(COMPOSE) --profile tools run --rm shopstream-migrate down 1

vet:
	go vet ./...

fmt:
	gofmt -w .

check: fmt vet test-race

tidy:
	go mod tidy

clean:
	rm -rf bin/
