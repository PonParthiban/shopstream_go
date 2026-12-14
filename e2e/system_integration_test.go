package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/PonParthiban/shopstream-go/internal/models"
	"github.com/PonParthiban/shopstream-go/internal/testharness"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func repoRoot(t *testing.T) string {
	t.Helper()
	root, err := filepath.Abs("..")
	require.NoError(t, err)
	return root
}

func TestSystem_HappyPath_CreatePayShip_EndToEnd(t *testing.T) {
	h := testharness.New(t, repoRoot(t))
	h.StartAll()

	ctx := context.Background()

	// 1. Register user, create product, place order, pay, and ship via real HTTP calls.
	userID, token := h.RegisterAndLogin("Alice E2E", "alice.e2e@example.com", "strongpassword123")
	product := h.CreateProduct(token, "Mechanical Keyboard", 14999, 10, "Peripherals")

	order := h.CreateOrder(token, []models.OrderItemRequest{
		{ProductID: product.ID, Quantity: 2},
	})
	assert.Equal(t, models.OrderStatusPending, order.Status)
	assert.Equal(t, int64(29998), order.TotalAmountCents)

	paid := h.TransitionOrder(token, order.ID, "pay")
	assert.Equal(t, models.OrderStatusPaid, paid.Status)

	shipped := h.TransitionOrder(token, order.ID, "ship")
	assert.Equal(t, models.OrderStatusShipped, shipped.Status)

	// 2. Assert all 3 outbox events are published in Postgres.
	require.Eventually(t, func() bool {
		var publishedCount int
		err := h.PGPool.QueryRow(
			ctx,
			"SELECT COUNT(*) FROM outbox_events WHERE aggregate_id = $1 AND published_at IS NOT NULL",
			order.ID,
		).Scan(&publishedCount)
		return err == nil && publishedCount == 3
	}, 15*time.Second, 100*time.Millisecond, "expected 3 published outbox events for order")

	// 3. Assert notifier persisted exactly 3 notifications (one per lifecycle event) and GET /api/notifications returns them.
	require.Eventually(t, func() bool {
		var notifCount int
		err := h.PGPool.QueryRow(
			ctx,
			"SELECT COUNT(*) FROM notifications WHERE order_id = $1 AND user_id = $2",
			order.ID, userID,
		).Scan(&notifCount)
		return err == nil && notifCount == 3
	}, 15*time.Second, 100*time.Millisecond, "expected 3 notification rows in Postgres")

	notifs := h.GetNotifications(token)
	require.Len(t, notifs, 3)

	// 4. Assert ClickHouse contains rows for all 3 event types with accurate status/previous_status and timing.
	require.Eventually(t, func() bool {
		var chCount uint64
		err := h.CHConn.QueryRow(
			ctx,
			"SELECT count() FROM shopstream_analytics.order_item_events WHERE order_id = $1",
			order.ID,
		).Scan(&chCount)
		return err == nil && chCount == 3
	}, 15*time.Second, 100*time.Millisecond, "expected 3 ClickHouse rows for order")

	rows, err := h.CHConn.Query(
		ctx,
		`SELECT event_type, status, previous_status, line_total_cents
		 FROM shopstream_analytics.order_item_events
		 WHERE order_id = $1
		 ORDER BY event_time ASC`,
		order.ID,
	)
	require.NoError(t, err)
	defer func() { _ = rows.Close() }()

	type chRow struct {
		eventType string
		status    string
		prev      string
		lineTotal int64
	}
	var got []chRow
	for rows.Next() {
		var r chRow
		require.NoError(t, rows.Scan(&r.eventType, &r.status, &r.prev, &r.lineTotal))
		got = append(got, r)
	}
	require.NoError(t, rows.Err())
	require.Len(t, got, 3)

	assert.Equal(t, chRow{models.OutboxEventOrderCreated, "pending", "", 29998}, got[0])
	assert.Equal(t, chRow{models.OutboxEventOrderPaid, "paid", "pending", 29998}, got[1])
	assert.Equal(t, chRow{models.OutboxEventOrderShipped, "shipped", "paid", 29998}, got[2])

	var durationMs *int64
	require.NoError(t, h.CHConn.QueryRow(
		ctx,
		`SELECT dateDiff('millisecond',
		        minIf(event_time, event_type = 'OrderCreated'),
		        maxIf(event_time, event_type = 'OrderShipped'))
		 FROM shopstream_analytics.order_item_events
		 WHERE order_id = $1`,
		order.ID,
	).Scan(&durationMs))
	require.NotNil(t, durationMs)
	assert.GreaterOrEqual(t, *durationMs, int64(0))
}

func TestSystem_CancellationPath_EndToEnd(t *testing.T) {
	h := testharness.New(t, repoRoot(t))
	h.StartAll()

	ctx := context.Background()
	userID, token := h.RegisterAndLogin("Bob Cancel", "bob.cancel@example.com", "strongpassword123")
	product := h.CreateProduct(token, "Ergonomic Chair", 25000, 10, "Furniture")

	order := h.CreateOrder(token, []models.OrderItemRequest{
		{ProductID: product.ID, Quantity: 3},
	})
	assert.Equal(t, 7, h.GetProduct(product.ID).Stock)

	cancelled := h.TransitionOrder(token, order.ID, "cancel")
	assert.Equal(t, models.OrderStatusCancelled, cancelled.Status)

	// Stock must be restored immediately upon cancellation commit.
	assert.Equal(t, 10, h.GetProduct(product.ID).Stock, "stock must return to pre-order level on cancellation")

	// Both OrderCreated and OrderCancelled published in outbox.
	require.Eventually(t, func() bool {
		var cnt int
		err := h.PGPool.QueryRow(
			ctx,
			"SELECT COUNT(*) FROM outbox_events WHERE aggregate_id = $1 AND published_at IS NOT NULL",
			order.ID,
		).Scan(&cnt)
		return err == nil && cnt == 2
	}, 15*time.Second, 100*time.Millisecond)

	// Notifier records both confirmation and cancellation notifications.
	require.Eventually(t, func() bool {
		var cnt int
		err := h.PGPool.QueryRow(
			ctx,
			"SELECT COUNT(*) FROM notifications WHERE order_id = $1 AND user_id = $2",
			order.ID, userID,
		).Scan(&cnt)
		return err == nil && cnt == 2
	}, 15*time.Second, 100*time.Millisecond)

	notifs := h.GetNotifications(token)
	require.Len(t, notifs, 2)
	joinedMsgs := notifs[0].Message + " | " + notifs[1].Message
	assert.Contains(t, joinedMsgs, "order confirmation sent")
	assert.Contains(t, joinedMsgs, "has been cancelled")

	// ClickHouse records both OrderCreated and OrderCancelled rows.
	require.Eventually(t, func() bool {
		var cnt uint64
		err := h.CHConn.QueryRow(
			ctx,
			"SELECT count() FROM shopstream_analytics.order_item_events WHERE order_id = $1 AND event_type = 'OrderCancelled'",
			order.ID,
		).Scan(&cnt)
		return err == nil && cnt == 1
	}, 15*time.Second, 100*time.Millisecond)

	var cancelPrev, cancelStatus string
	require.NoError(t, h.CHConn.QueryRow(
		ctx,
		"SELECT previous_status, status FROM shopstream_analytics.order_item_events WHERE order_id = $1 AND event_type = 'OrderCancelled' LIMIT 1",
		order.ID,
	).Scan(&cancelPrev, &cancelStatus))
	assert.Equal(t, "pending", cancelPrev)
	assert.Equal(t, "cancelled", cancelStatus)
}

func TestSystem_ConsumerIndependence_EndToEnd(t *testing.T) {
	h := testharness.New(t, repoRoot(t))
	h.StartAll()

	ctx := context.Background()
	userID, token := h.RegisterAndLogin("Carol Independent", "carol@example.com", "strongpassword123")
	product := h.CreateProduct(token, "USB Microphone", 8900, 10, "Audio")

	// Stop ONLY cmd/notifier while cmd/api and cmd/analytics stay up.
	h.StopNotifier()

	order := h.CreateOrder(token, []models.OrderItemRequest{
		{ProductID: product.ID, Quantity: 1},
	})
	_ = h.TransitionOrder(token, order.ID, "pay")

	// Outbox relay publishes both events while notifier is down.
	require.Eventually(t, func() bool {
		var cnt int
		err := h.PGPool.QueryRow(
			ctx,
			"SELECT COUNT(*) FROM outbox_events WHERE aggregate_id = $1 AND published_at IS NOT NULL",
			order.ID,
		).Scan(&cnt)
		return err == nil && cnt == 2
	}, 15*time.Second, 100*time.Millisecond)

	// cmd/analytics processes both events into ClickHouse independently while notifier is down.
	require.Eventually(t, func() bool {
		var cnt uint64
		err := h.CHConn.QueryRow(
			ctx,
			"SELECT count() FROM shopstream_analytics.order_item_events WHERE order_id = $1",
			order.ID,
		).Scan(&cnt)
		return err == nil && cnt == 2
	}, 15*time.Second, 100*time.Millisecond)

	// Notifier is still down -> 0 notifications in Postgres.
	var notifWhileDown int
	require.NoError(t, h.PGPool.QueryRow(ctx, "SELECT COUNT(*) FROM notifications WHERE order_id = $1", order.ID).Scan(&notifWhileDown))
	assert.Equal(t, 0, notifWhileDown)

	// Restart cmd/notifier -> catches up on backlog from shopstream-notifications offset.
	h.StartNotifier()

	require.Eventually(t, func() bool {
		var cnt int
		err := h.PGPool.QueryRow(
			ctx,
			"SELECT COUNT(*) FROM notifications WHERE order_id = $1 AND user_id = $2",
			order.ID, userID,
		).Scan(&cnt)
		return err == nil && cnt == 2
	}, 15*time.Second, 100*time.Millisecond)
}

func TestSystem_GracefulShutdownUnderLoad_EndToEnd(t *testing.T) {
	h := testharness.New(t, repoRoot(t))
	h.StartAll()

	ctx := context.Background()
	userID, token := h.RegisterAndLogin("Dave Load", "dave.load@example.com", "strongpassword123")
	product := h.CreateProduct(token, "SSD Drive", 9900, 100, "Storage")

	type orderOutcome struct {
		id             string
		expectedEvents int
		expectedStatus models.OrderStatus
	}

	var (
		mu       sync.Mutex
		outcomes []orderOutcome
		wg       sync.WaitGroup
	)

	const workers = 6
	const ordersPerWorker = 3

	stopSignaled := make(chan struct{})
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < ordersPerWorker; i++ {
				select {
				case <-stopSignaled:
					return
				default:
				}

				createBody, _ := json.Marshal(models.CreateOrderRequest{
					Items: []models.OrderItemRequest{{ProductID: product.ID, Quantity: 1}},
				})
				status, resp, err := h.RawDo(http.MethodPost, "/api/orders", token, createBody)
				if err != nil || status != http.StatusCreated {
					continue
				}
				var orderEnv struct {
					Data models.Order `json:"data"`
				}
				if err := json.Unmarshal(resp, &orderEnv); err != nil {
					continue
				}

				out := orderOutcome{
					id:             orderEnv.Data.ID.String(),
					expectedEvents: 1,
					expectedStatus: models.OrderStatusPending,
				}

				pStatus, _, pErr := h.RawDo(http.MethodPost, fmt.Sprintf("/api/orders/%s/pay", orderEnv.Data.ID), token, nil)
				if pErr == nil && pStatus == http.StatusOK {
					out.expectedEvents = 2
					out.expectedStatus = models.OrderStatusPaid

					sStatus, _, sErr := h.RawDo(http.MethodPost, fmt.Sprintf("/api/orders/%s/ship", orderEnv.Data.ID), token, nil)
					if sErr == nil && sStatus == http.StatusOK {
						out.expectedEvents = 3
						out.expectedStatus = models.OrderStatusShipped
					}
				}

				mu.Lock()
				outcomes = append(outcomes, out)
				mu.Unlock()
			}
		}()
	}

	// Let some concurrent load accumulate, then send SIGTERM to all three binaries simultaneously.
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(outcomes) >= 2
	}, 10*time.Second, 20*time.Millisecond)

	close(stopSignaled)
	h.StopAll()
	wg.Wait()

	mu.Lock()
	recorded := make([]orderOutcome, len(outcomes))
	copy(recorded, outcomes)
	mu.Unlock()
	require.NotEmpty(t, recorded)

	// Verify DB consistency immediately after shutdown: every persisted order has matching outbox_events.
	var totalOrders, totalOutbox int
	require.NoError(t, h.PGPool.QueryRow(ctx, "SELECT COUNT(*) FROM orders WHERE user_id = $1", userID).Scan(&totalOrders))
	require.NoError(t, h.PGPool.QueryRow(ctx, "SELECT COUNT(*) FROM outbox_events").Scan(&totalOutbox))
	require.GreaterOrEqual(t, totalOrders, len(recorded))
	require.GreaterOrEqual(t, totalOutbox, totalOrders)

	for _, o := range recorded {
		var status string
		require.NoError(t, h.PGPool.QueryRow(ctx, "SELECT status FROM orders WHERE id = $1", o.id).Scan(&status))
		assert.Equal(t, string(o.expectedStatus), status)

		var evCnt int
		require.NoError(t, h.PGPool.QueryRow(ctx, "SELECT COUNT(*) FROM outbox_events WHERE aggregate_id = $1", o.id).Scan(&evCnt))
		assert.GreaterOrEqual(t, evCnt, o.expectedEvents)
	}

	// Restart all 3 services and confirm all in-flight outbox events drain to Redpanda, Postgres notifications (exact 1:1), and ClickHouse.
	h.StartAll()

	require.Eventually(t, func() bool {
		var unpublished int
		err := h.PGPool.QueryRow(ctx, "SELECT COUNT(*) FROM outbox_events WHERE published_at IS NULL").Scan(&unpublished)
		return err == nil && unpublished == 0
	}, 15*time.Second, 100*time.Millisecond, "all outbox events must drain after restart")

	// Notifier guarantee: exactly 1 notification per outbox_event (no loss, no duplicate).
	require.Eventually(t, func() bool {
		var notifCount int
		err := h.PGPool.QueryRow(ctx, "SELECT COUNT(*) FROM notifications WHERE user_id = $1", userID).Scan(&notifCount)
		return err == nil && notifCount == totalOutbox
	}, 15*time.Second, 100*time.Millisecond, "notifier must persist exact 1:1 notifications after restart")

	// Analytics catch-up: every outbox event has at least 1 row in ClickHouse.
	require.Eventually(t, func() bool {
		var distinctEvents uint64
		err := h.CHConn.QueryRow(ctx, "SELECT uniqExact(event_id) FROM shopstream_analytics.order_item_events WHERE user_id = $1", userID).Scan(&distinctEvents)
		return err == nil && distinctEvents == uint64(totalOutbox)
	}, 15*time.Second, 100*time.Millisecond, "analytics must ingest every event after restart")
}
