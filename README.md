# ShopStream Go REST API (Phase 2 – PostgreSQL)

ShopStream is an event-driven e-commerce platform backend written in Go with Gin and PostgreSQL (`pgx/v5`). Phase 2 replaces runtime in-memory storage with PostgreSQL persistence, numbered SQL migrations (`golang-migrate`), and serializable/row-locked atomic stock deduction inside database transactions.

## Architecture

```
shopstream-go/
├── cmd/api/main.go               # Composition root: config, pgxpool ping/close, DI wiring, graceful shutdown
├── migrations/                   # Numbered up/down SQL migrations + go:embed FS
├── internal/
│   ├── config/                   # Env var loading, defaults, and startup validation (DATABASE_URL, JWT_SECRET)
│   ├── models/                   # Domain entities, DTOs, and JSON response envelopes
│   ├── repository/               # Repository interfaces, pgx Postgres stores, and in-memory stores (unit tests)
│   ├── services/                 # Business logic, validation, typed errors, JWT service
│   ├── middleware/               # Request logging (slog), JSON panic recovery, JWT auth + dev bypass
│   ├── handlers/                 # HTTP parsing, response envelopes, centralized error mapping
│   └── routes/                   # Gin router, route groups, 404/405 JSON handlers
├── docker-compose.yml            # Local PostgreSQL + migrate service
├── .env.example
├── Makefile
├── go.mod
└── go.sum
```

### Persistence & Concurrency Design
- **Runtime Storage:** PostgreSQL via `pgxpool.Pool` exclusively (`PostgresProductRepository`, `PostgresUserRepository`, `PostgresOrderRepository`, `PostgresTransactor`). The `InMemory*` implementations remain in `internal/repository` for fast service/handler unit tests.
- **Atomic Stock Deduction:** `OrderService.Create` executes inside `PostgresTransactor.WithinTransaction` (`pool.BeginTx` / `tx.Commit` / `tx.Rollback`). Product rows are locked in deterministic `product_id` order (`SELECT ... FOR UPDATE`) to prevent deadlocks across multi-item orders, checked for existence (`404`) and stock (`409`), decremented, and persisted alongside `orders` and `order_items` in a single transaction.
- **Dedicated Network & Volume:** All containers run on the explicit `shopstream-net` bridge network, use `COMPOSE_PROJECT_NAME=shopstream` (`.env` and `docker compose -p shopstream`), and store state in explicitly named `shopstream-*` volumes (`shopstream-pg-data`).

### Docker Isolation, Host Ports & Logical Namespacing

To avoid colliding with other local stacks on the same machine, ShopStream uses non-default host ports, `shopstream-` resource names, and dedicated logical namespaces across Phase 2–5 services:

| Component | Container / Service Name | Host Port | Container Port | Volume / Logical Namespace | Phase |
| --- | --- | --- | --- | --- | --- |
| PostgreSQL | `shopstream-postgres` | `5433` | `5432` | Volume `shopstream-pg-data`, DB `shopstream` | Phase 2 |
| Migrations | `shopstream-migrate` | — | — | Runs `./migrations` against `shopstream-postgres` | Phase 2 |
| Kafka / Redpanda | `shopstream-redpanda` | `19092` | `9092` / `19092` | Volume `shopstream-redpanda-data`, topics `shopstream.*` (`shopstream.orders.created`, `shopstream.inventory.updated`) | Phase 3 |
| Redpanda Console | `shopstream-console` | `18080` | `8080` | — | Phase 3 |
| ClickHouse | `shopstream-clickhouse` | `18123` (HTTP), `19000` (Native) | `8123`, `9000` | Volume `shopstream-clickhouse-data`, DB `shopstream_analytics` | Phase 5 |

- **Error Mapping:** `internal/repository/pg_errors.go` maps `pgx.ErrNoRows` → `repository.ErrNotFound` and SQLSTATE `23505` (unique violation) → `repository.ErrConflict` in one place.

## Environment Variables

Copy `.env.example` or export variables directly:

| Variable | Required | Default | Description |
| --- | --- | --- | --- |
| `PORT` | No | `8080` | HTTP listen port (`1`–`65535`) |
| `GIN_MODE` | No | `debug` | Gin mode (`debug`, `release`, `test`) |
| `DATABASE_URL` | **Yes** | — | PostgreSQL connection URL (`postgres://...` or `postgresql://...`) |
| `JWT_SECRET` | **Yes** | — | HS256 signing secret (minimum 32 characters) |
| `JWT_EXPIRY` | No | `24h` | JWT lifetime duration (positive Go duration) |
| `AUTH_DISABLED` | No | `false` | Local testing only: bypass JWT auth and seed/inject dummy dev user (`00000000-0000-0000-0000-000000000001`). Never enable in production. |
| `READ_TIMEOUT` | No | `10s` | HTTP server read timeout |
| `WRITE_TIMEOUT` | No | `10s` | HTTP server write timeout |
| `IDLE_TIMEOUT` | No | `60s` | HTTP server keep-alive idle timeout |
| `SHUTDOWN_TIMEOUT` | No | `10s` | Graceful shutdown wait timeout |

## Setup, Migrations, Run, and Test

PostgreSQL is required to run the server.

```bash
# 1. Start local PostgreSQL via Docker Compose (container shopstream-postgres on localhost:5433)
make db-up
# or: docker compose -p shopstream up -d --wait shopstream-postgres

# 2. Apply SQL migrations
make migrate-up
# or: docker compose -p shopstream --profile tools run --rm shopstream-migrate up

# 3. Export required environment variables
export DATABASE_URL="postgres://shopstream:shopstream_dev_password@localhost:5433/shopstream?sslmode=disable"
export JWT_SECRET="replace-this-with-a-secure-32-plus-character-secret"
export PORT=8080
export GIN_MODE=debug

# 4. Run the API server
make run
# or: go run ./cmd/api

# 5. Build the binary
make build

# 6. Run formatting check, go vet, and unit tests (no DB required)
gofmt -l .
go vet ./...
go test -count=1 -race -v ./...

# 7. Run full unit + PostgreSQL integration tests (requires Docker Postgres running)
make test-integration
# or: INTEGRATION_TESTS=true go test -p 1 -count=1 -race -v ./...
```

> Note: Integration tests use `TEST_DATABASE_URL` (falling back to `DATABASE_URL`, or `postgres://shopstream:shopstream_dev_password@localhost:5433/shopstream?sslmode=disable`) and truncate tables between test functions. Use `-p 1` when running integration tests across packages against a single database.

## API Endpoints & Curl Examples

ShopStream supports two modes for running curl commands:

1. **Normal JWT Auth Mode (`AUTH_DISABLED=false`, default):** Register, login, and pass `-H "Authorization: Bearer $TOKEN"` on protected endpoints.
2. **Local Development Bypass Mode (`AUTH_DISABLED=true`):** Start the server with `AUTH_DISABLED=true` (logs a startup warning and idempotently seeds `dev@local.test` in PostgreSQL). All protected endpoints work **without** an `Authorization` header and use the fixed dummy dev user ID `00000000-0000-0000-0000-000000000001`.

### Health & Root
```bash
curl -s http://localhost:8080/
curl -s http://localhost:8080/health
```

### Users
```bash
# Register
curl -s -X POST http://localhost:8080/api/users/register \
  -H "Content-Type: application/json" \
  -d '{"name":"Alice","email":"alice@example.com","password":"strongpassword123"}'

# Login (returns JWT)
curl -s -X POST http://localhost:8080/api/users/login \
  -H "Content-Type: application/json" \
  -d '{"email":"alice@example.com","password":"strongpassword123"}'

# Current user profile (auth required)
curl -s http://localhost:8080/api/users/me \
  -H "Authorization: Bearer $TOKEN"
```

### Products
```bash
# List products (public, paginated)
curl -s "http://localhost:8080/api/products?limit=20&offset=0"

# Get product by ID (public)
curl -s "http://localhost:8080/api/products/$PRODUCT_ID"

# Create product (auth required)
curl -s -X POST http://localhost:8080/api/products \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"name":"Mechanical Keyboard","description":"Tactile switches","price_cents":12999,"stock":10,"category":"Peripherals"}'

# Update product (auth required)
curl -s -X PUT "http://localhost:8080/api/products/$PRODUCT_ID" \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"name":"Mechanical Keyboard Pro","description":"Hot-swappable","price_cents":14999,"stock":8,"category":"Peripherals"}'

# Delete product (auth required, returns 204)
curl -i -X DELETE "http://localhost:8080/api/products/$PRODUCT_ID" \
  -H "Authorization: Bearer $TOKEN"
```

### Inventory
```bash
# Get inventory for a product (auth required)
curl -s "http://localhost:8080/api/inventory/$PRODUCT_ID" \
  -H "Authorization: Bearer $TOKEN"

# Set absolute stock quantity >= 0 (auth required)
curl -s -X PATCH "http://localhost:8080/api/inventory/$PRODUCT_ID" \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"quantity":25}'
```

### Orders
```bash
# Create order (auth required; server computes prices and atomically deducts stock)
curl -s -X POST http://localhost:8080/api/orders \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d "{\"items\":[{\"product_id\":\"$PRODUCT_ID\",\"quantity\":2}]}"

# List authenticated user's orders (auth required, paginated)
curl -s "http://localhost:8080/api/orders?limit=20&offset=0" \
  -H "Authorization: Bearer $TOKEN"

# Get specific order owned by authenticated user (auth required; 404 for other users' orders)
curl -s "http://localhost:8080/api/orders/$ORDER_ID" \
  -H "Authorization: Bearer $TOKEN"
```

### Full End-to-End Flow

#### Mode 1: Normal Auth Flow (Register → Login → Create Product → Create Order → List Orders)
```bash
# 1. Register
curl -s -X POST http://localhost:8080/api/users/register \
  -H "Content-Type: application/json" \
  -d '{"name":"Alice","email":"alice@example.com","password":"strongpassword123"}'

# 2. Login and extract JWT (requires jq)
TOKEN=$(curl -s -X POST http://localhost:8080/api/users/login \
  -H "Content-Type: application/json" \
  -d '{"email":"alice@example.com","password":"strongpassword123"}' | jq -r '.data.token')

# 3. Create a product and capture its ID
PRODUCT_ID=$(curl -s -X POST http://localhost:8080/api/products \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"name":"USB-C Dock","description":"Dual 4K","price_cents":8999,"stock":15,"category":"Accessories"}' | jq -r '.data.id')

# 4. Create an order for 2 units
ORDER_ID=$(curl -s -X POST http://localhost:8080/api/orders \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d "{\"items\":[{\"product_id\":\"$PRODUCT_ID\",\"quantity\":2}]}" | jq -r '.data.id')

# 5. List orders and verify order + stock deduction
curl -s http://localhost:8080/api/orders \
  -H "Authorization: Bearer $TOKEN"
curl -s "http://localhost:8080/api/inventory/$PRODUCT_ID" \
  -H "Authorization: Bearer $TOKEN"
```

#### Mode 2: Local Testing with `AUTH_DISABLED=true` (No Authorization Header)
With `AUTH_DISABLED=true` set when starting the server, all protected endpoints work without an `Authorization` header and `GET /api/users/me` returns the seeded dev user (`00000000-0000-0000-0000-000000000001`):
```bash
# Start server with auth bypassed for local testing
DATABASE_URL="postgres://shopstream:shopstream_dev_password@localhost:5433/shopstream?sslmode=disable" \
AUTH_DISABLED=true \
JWT_SECRET="replace-this-with-a-secure-32-plus-character-secret" \
go run ./cmd/api

# Verify seeded dev profile
curl -s http://localhost:8080/api/users/me -H "Authorization: Bearer garbage"

# Create product, place order, and list orders without Authorization header
PRODUCT_ID=$(curl -s -X POST http://localhost:8080/api/products \
  -H "Content-Type: application/json" \
  -d '{"name":"USB-C Dock","description":"Dual 4K","price_cents":8999,"stock":15,"category":"Accessories"}' | jq -r '.data.id')

curl -s -X POST http://localhost:8080/api/orders \
  -H "Content-Type: application/json" \
  -d "{\"items\":[{\"product_id\":\"$PRODUCT_ID\",\"quantity\":2}]}"

curl -s http://localhost:8080/api/orders
```

## Phase 3 Readiness (Transactional Outbox & Kafka/Redpanda)

When adding event publishing in Phase 3:
1. **Outbox Migration:** Add a new migration (`000004_create_outbox_events.up.sql` / `.down.sql`) for an `outbox_events` table (`id`, `aggregate_type`, `aggregate_id`, `event_type`, `payload` JSONB, `created_at`, `published_at`).
2. **Atomic Event Recording:** Inside `OrderService.Create`'s `PostgresTransactor.WithinTransaction` block (at the existing Phase 3 seam comment), call an `OutboxRepository.Insert(txCtx, ...)` method so the `OrderCreated` event is committed atomically in the same PostgreSQL transaction as the stock deduction and `orders`/`order_items` inserts.
3. **Kafka/Redpanda Producer Hook:** Run a background outbox relay worker (or CDC consumer) that polls/claims unpublished rows from `outbox_events`, publishes `OrderCreated` messages to Kafka/Redpanda, and marks `published_at`, shutting down cleanly on the same `signal.NotifyContext` used by `cmd/api/main.go`.
