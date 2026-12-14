.PHONY: run build test test-race test-integration vet fmt check tidy clean db-up db-down migrate-up migrate-down

BINARY_NAME := shopstream-api
COMPOSE := docker compose -p shopstream

run:
	go run ./cmd/api

build:
	go build -o bin/$(BINARY_NAME) ./cmd/api

test:
	go test -v ./...

test-race:
	go test -count=1 -race -v ./...

test-integration:
	INTEGRATION_TESTS=true go test -p 1 -count=1 -race -v ./...

db-up:
	$(COMPOSE) up -d --wait shopstream-postgres

db-down:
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
