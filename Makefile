.PHONY: run run-notifier run-analytics build build-notifier build-analytics test test-race test-integration vet fmt check tidy clean db-up db-down kafka-up kafka-down clickhouse-up clickhouse-down clickhouse-schema stack-up stack-down migrate-up migrate-down

BINARY_NAME := shopstream-api
NOTIFIER_BINARY_NAME := shopstream-notifier
ANALYTICS_BINARY_NAME := shopstream-analytics
COMPOSE := docker compose -p shopstream

run:
	go run ./cmd/api

run-notifier:
	go run ./cmd/notifier

run-analytics:
	go run ./cmd/analytics

build:
	go build -o bin/$(BINARY_NAME) ./cmd/api

build-notifier:
	go build -o bin/$(NOTIFIER_BINARY_NAME) ./cmd/notifier

build-analytics:
	go build -o bin/$(ANALYTICS_BINARY_NAME) ./cmd/analytics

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

clickhouse-up:
	$(COMPOSE) up -d --wait shopstream-clickhouse

clickhouse-down:
	$(COMPOSE) stop shopstream-clickhouse

clickhouse-schema:
	docker exec -i shopstream-clickhouse clickhouse-client --user shopstream --password shopstream_dev_password --multiquery < migrations/clickhouse/001_create_order_item_events.sql

stack-up:
	$(COMPOSE) up -d --wait shopstream-postgres shopstream-redpanda shopstream-redpanda-console shopstream-clickhouse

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
