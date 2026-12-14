# ShopStream Go Platform (Phase 4 – Notification Service)

ShopStream is an event-driven e-commerce platform backend written in Go with Gin, PostgreSQL (`pgx/v5`), and Redpanda (`franz-go`). Phase 4 adds a standalone notification consumer binary (`cmd/notifier`) with transactional event deduplication (`processed_events`) and notification persistence (`notifications`), plus `GET /api/notifications` on the REST API.

## Architecture

```
shopstream-go/
├── cmd/
│   ├── api/main.go               # API server: HTTP endpoints, outbox relay worker, graceful shutdown
│   └── notifier/main.go          # Standalone notification consumer binary (shopstream-notifications)
├── migrations/                   # Numbered up/down SQL migrations + go:embed FS
├── internal/
│   ├── config/                   # Env var loading & validation (API and Notifier configs)
│   ├── models/                   # Domain entities, DTOs, outbox & notification models
│   ├── outbox/                   # Kafka/Redpanda publisher (franz-go) and outbox relay worker
│   ├── notifier/                 # Kafka consumer, LogNotifier, and Postgres dedup repository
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
- **Transactional Outbox & Relay (`internal/outbox`):** `OrderService.Create` writes an `OrderCreated` record into `outbox_events` inside the same `pgx` transaction as stock deduction and `orders`/`order_items` inserts. A background `RelayWorker` goroutine polls unpublished rows (`WHERE published_at IS NULL`) and publishes them to `shopstream.orders.created` keyed by `aggregate_id` (`order.ID`) using `franz-go`, delivering **at-least-once** semantics.

## Environment Variables

Copy `.env.example` or export variables directly:

| Variable | Required | Default | Description |
| --- | --- | --- | --- |
| `PORT` | No | `8080` | HTTP listen port (`1`–`65535`) |
| `GIN_MODE` | No | `debug` | Gin mode (`debug`, `release`, `test`) |
| `DATABASE_URL` | **Yes** | — | PostgreSQL connection URL (`postgres://...` or `postgresql://...`) |
| `REDPANDA_BROKERS` | No | `localhost:19092` | Comma-separated Kafka/Redpanda bootstrap broker addresses |
| `OUTBOX_POLL_INTERVAL` | No | `1s` | Poll interval for the background outbox relay worker (API) |
| `NOTIFIER_CONSUMER_GROUP` | No | `shopstream-notifications` | Kafka consumer group ID (`cmd/notifier`) |
| `NOTIFIER_TOPIC` | No | `shopstream.orders.created` | Topic consumed by `cmd/notifier` |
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
# 1. Start local PostgreSQL and Redpanda + Console via Docker Compose
make stack-up
# or separately: make db-up && make kafka-up

# 2. Apply SQL migrations
make migrate-up
# or: docker compose -p shopstream --profile tools run --rm shopstream-migrate up

# 3. Export required environment variables
export DATABASE_URL="postgres://shopstream:shopstream_dev_password@localhost:5433/shopstream?sslmode=disable"
export REDPANDA_BROKERS="localhost:19092"
export OUTBOX_POLL_INTERVAL="1s"
export JWT_SECRET="replace-this-with-a-secure-32-plus-character-secret"
export PORT=8080
export GIN_MODE=debug

# 4. Run the API server (starts HTTP server + background outbox relay worker)
make run
# or: go run ./cmd/api

# 5. In a second terminal, run the standalone Notification Service consumer
make run-notifier
# or: go run ./cmd/notifier

# 6. Build binaries
make build
make build-notifier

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

# Pay a pending order (pending -> paid; emits OrderPaid)
curl -s -X POST "http://localhost:8080/api/orders/$ORDER_ID/pay" \
  -H "Authorization: Bearer $TOKEN"

# Ship a paid order (paid -> shipped; emits OrderShipped)
curl -s -X POST "http://localhost:8080/api/orders/$ORDER_ID/ship" \
  -H "Authorization: Bearer $TOKEN"

# Cancel a pending or paid order (pending|paid -> cancelled; emits OrderCancelled)
curl -s -X POST "http://localhost:8080/api/orders/$ORDER_ID/cancel" \
  -H "Authorization: Bearer $TOKEN"
```

### Notifications
```bash
# List authenticated user's persisted notifications (auth required, paginated)
curl -s "http://localhost:8080/api/notifications?limit=20&offset=0" \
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

# 5. Transition order lifecycle: pay -> ship
curl -s -X POST "http://localhost:8080/api/orders/$ORDER_ID/pay" \
  -H "Authorization: Bearer $TOKEN"
curl -s -X POST "http://localhost:8080/api/orders/$ORDER_ID/ship" \
  -H "Authorization: Bearer $TOKEN"

# 6. List orders, inventory, and notifications generated asynchronously by cmd/notifier
curl -s http://localhost:8080/api/orders \
  -H "Authorization: Bearer $TOKEN"
curl -s "http://localhost:8080/api/inventory/$PRODUCT_ID" \
  -H "Authorization: Bearer $TOKEN"
curl -s http://localhost:8080/api/notifications \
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

## Outbox Relay Worker & Kafka/Redpanda Topics

### Topic Naming, Lifecycle Events & Partitioning
- `shopstream.orders.created` — Serves as the single order lifecycle events topic (kept on one topic so every event for a given order lands on the same partition in causal order).
  - **Event Types (`event_type` header):**
    - `OrderCreated` — Order placed (`status: "pending"`)
    - `OrderPaid` — Payment recorded (`pending -> paid`, includes `previous_status`)
    - `OrderShipped` — Order shipped (`paid -> shipped`, includes `previous_status`)
    - `OrderCancelled` — Order cancelled (`pending|paid -> cancelled`, includes `previous_status`; refund handling is out of scope)
  - **Key:** `aggregate_id` (`order.ID` UUID string) so all lifecycle events for an order preserve partition ordering.
  - **Headers:** `event_id`, `event_type`, `aggregate_type`.
  - **Payload:** JSON-serialized `Order` (plus optional `previous_status` on transitions).
  - **Delivery Guarantee:** At-least-once (downstream consumers deduplicate by `event_id`).

### Relay Worker Behavior
- Configured via `REDPANDA_BROKERS` (default `localhost:19092`) and `OUTBOX_POLL_INTERVAL` (default `1s`).
- `cmd/api/main.go` verifies Redpanda connectivity (`Ping`) at startup, runs `RelayWorker.Run` in a background goroutine, retries failed publishes with exponential backoff (up to `30s`) without dropping unpublished rows, and drains/closes cleanly on `SIGINT`/`SIGTERM`.

### Manually Inspecting / Consuming Events for Debugging
- **Redpanda Console UI:** Open `http://localhost:18080` in your browser to browse topics, partitions, headers, and message payloads.
- **Using `rpk` inside the container:**
  ```bash
  docker exec -it shopstream-postgres psql -U shopstream -d shopstream -c "SELECT id, aggregate_id, event_type, published_at FROM outbox_events ORDER BY created_at DESC LIMIT 10;"
  docker exec -it shopstream-redpanda rpk topic consume shopstream.orders.created --offset start --format '%k | %h | %v\n'
  ```
- **Using `kcat` from the host:**
  ```bash
  kcat -b localhost:19092 -t shopstream.orders.created -C -o beginning -f 'Key=%k Headers=%h Value=%s\n'
  ```

## Phase 5 Readiness (ClickHouse Analytics Consumer)

When building the Phase 5 ClickHouse analytics consumer:
1. **Independent Consumer Group:** Subscribe to `shopstream.orders.created` using its own consumer group (e.g., `shopstream-analytics`) so analytics reads every lifecycle event (`OrderCreated`, `OrderPaid`, `OrderShipped`, `OrderCancelled`) independently from `shopstream-notifications`.
2. **Lifecycle Status Tracking:** Because the `orders_events` ClickHouse table records `status` at event time (alongside `total_amount_cents`, `items`, `created_at`), all four lifecycle events populate it cleanly with no schema changes required, enabling queries such as average time from placed (`pending`) to `shipped`.
3. **Host Ports:** Phase 5 ClickHouse will bind host ports `18123` (HTTP) and `19000` (Native) on `shopstream-net` with explicit volume `shopstream-clickhouse-data`.

## Notification Service (`cmd/notifier`) Operations & Debugging

- **Deduplication & Delivery Guarantee:** `OrderCreatedHandler` executes `INSERT INTO processed_events ... ON CONFLICT DO NOTHING` and `INSERT INTO notifications ...` inside one PostgreSQL transaction, committing Kafka offsets manually only afterward. DB persistence is strictly atomic (zero duplicate notifications on Kafka redelivery or crash-before-commit). Note that once a real external email/SMS provider is plugged behind `Notifier`, calling it inside the DB transaction leaves a narrow window where a crash after external send and before DB commit could cause an at-least-once duplicate external send (solved later if needed via an async delivery status column).
- **Maintenance Note (`processed_events` pruning):** `processed_events` grows monotonically; schedule a periodic retention job (e.g., `DELETE FROM processed_events WHERE processed_at < NOW() - INTERVAL '30 days'`) once events are older than the broker's retention window so Redpanda cannot redeliver them.
- **Manually Publish a Test Event for Debugging (`rpk`):**
  ```bash
  # Inspect notifications created by the notifier
  docker exec -it shopstream-postgres psql -U shopstream -d shopstream -c "SELECT id, order_id, user_id, channel, status, sent_at FROM notifications ORDER BY sent_at DESC LIMIT 10;"

  # Manually produce a synthetic OrderCreated event (replace ORDER_ID and USER_ID with existing UUIDs from orders/users)
  EVENT_ID=$(uuidgen)
  printf '%s\n' "{\"id\":\"$ORDER_ID\",\"user_id\":\"$USER_ID\",\"items\":[],\"total_amount_cents\":1000,\"status\":\"pending\",\"created_at\":\"2026-12-14T00:00:00Z\"}" | \
    docker exec -i shopstream-redpanda rpk topic produce shopstream.orders.created \
      -k "$ORDER_ID" \
      -H "event_id:$EVENT_ID" \
      -H "event_type:OrderCreated"
  ```
