package notifier

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/PonParthiban/shopstream-go/internal/models"
	"github.com/PonParthiban/shopstream-go/internal/repository"
	"github.com/google/uuid"
)

// ErrPermanent marks non-retryable message failures (e.g. malformed JSON or invalid headers)
// so the consumer can dead-letter log and commit past the poison message.
var ErrPermanent = errors.New("permanent message processing error")

// Notifier delivers a notification for a processed order lifecycle event.
type Notifier interface {
	Notify(ctx context.Context, eventType string, order models.Order) error
}

// LogNotifier simulates email delivery via structured slog output.
type LogNotifier struct {
	logger *slog.Logger
}

// NewLogNotifier constructs a LogNotifier using the provided slog.Logger.
func NewLogNotifier(logger *slog.Logger) *LogNotifier {
	if logger == nil {
		logger = slog.Default()
	}
	return &LogNotifier{logger: logger}
}

// Notify logs a simulated order lifecycle notification.
func (n *LogNotifier) Notify(ctx context.Context, eventType string, order models.Order) error {
	msg, err := FormatOrderNotification(eventType, order)
	if err != nil {
		return err
	}
	n.logger.InfoContext(ctx, msg,
		slog.String("event_type", eventType),
		slog.String("user_id", order.UserID.String()),
		slog.String("order_id", order.ID.String()),
		slog.Int64("total_amount_cents", order.TotalAmountCents),
		slog.String("channel", models.NotificationChannelEmail),
	)
	return nil
}

// FormatOrderNotification builds the human-readable notification message for each order lifecycle event.
func FormatOrderNotification(eventType string, order models.Order) (string, error) {
	switch eventType {
	case models.OutboxEventOrderCreated:
		return fmt.Sprintf(
			"order confirmation sent to user %s for order %s, total %d cents",
			order.UserID,
			order.ID,
			order.TotalAmountCents,
		), nil
	case models.OutboxEventOrderPaid:
		return fmt.Sprintf(
			"payment received for order %s (user %s, total %d cents)",
			order.ID,
			order.UserID,
			order.TotalAmountCents,
		), nil
	case models.OutboxEventOrderShipped:
		return fmt.Sprintf(
			"your order %s has shipped (user %s)",
			order.ID,
			order.UserID,
		), nil
	case models.OutboxEventOrderCancelled:
		return fmt.Sprintf(
			"your order %s has been cancelled (user %s)",
			order.ID,
			order.UserID,
		), nil
	default:
		return "", fmt.Errorf("%w: unsupported event_type %q", ErrPermanent, eventType)
	}
}

// OrderEventHandler deduplicates order lifecycle events, invokes Notifier, and persists Notification atomically.
// Tradeoff note: if a future external email/SMS provider is invoked inside Notify within the DB transaction
// and a crash occurs after external send but before DB commit, redelivery could send a duplicate external message.
// Within PostgreSQL, processed_events + notifications are strictly atomic and never duplicate.
type OrderEventHandler struct {
	dedupRepo        DedupRepository
	notificationRepo repository.NotificationRepository
	transactor       repository.Transactor
	notifier         Notifier
	logger           *slog.Logger
}

// NewOrderEventHandler constructs an OrderEventHandler supporting all order lifecycle event types.
func NewOrderEventHandler(
	dedupRepo DedupRepository,
	notificationRepo repository.NotificationRepository,
	transactor repository.Transactor,
	notifier Notifier,
	logger *slog.Logger,
) *OrderEventHandler {
	if logger == nil {
		logger = slog.Default()
	}
	return &OrderEventHandler{
		dedupRepo:        dedupRepo,
		notificationRepo: notificationRepo,
		transactor:       transactor,
		notifier:         notifier,
		logger:           logger,
	}
}

// Handle processes a single Kafka message payload + headers idempotently across all order lifecycle events.
func (h *OrderEventHandler) Handle(ctx context.Context, headers map[string]string, value []byte) error {
	rawEventID, ok := headers["event_id"]
	if !ok || rawEventID == "" {
		return fmt.Errorf("%w: missing event_id header", ErrPermanent)
	}
	eventID, err := uuid.Parse(rawEventID)
	if err != nil || eventID == uuid.Nil {
		return fmt.Errorf("%w: invalid event_id header %q", ErrPermanent, rawEventID)
	}

	eventType := headers["event_type"]
	if eventType == "" {
		eventType = models.OutboxEventOrderCreated
	}

	var order models.Order
	if err := json.Unmarshal(value, &order); err != nil {
		return fmt.Errorf("%w: malformed order payload: %v", ErrPermanent, err)
	}
	if order.ID == uuid.Nil || order.UserID == uuid.Nil {
		return fmt.Errorf("%w: order payload missing id or user_id", ErrPermanent)
	}

	msg, err := FormatOrderNotification(eventType, order)
	if err != nil {
		return err
	}

	runUnit := func(txCtx context.Context) error {
		inserted, err := h.dedupRepo.InsertIfNew(txCtx, eventID)
		if err != nil {
			return fmt.Errorf("record processed event: %w", err)
		}
		if !inserted {
			h.logger.InfoContext(txCtx, "duplicate event skipped",
				slog.String("event_id", eventID.String()),
				slog.String("event_type", eventType),
				slog.String("order_id", order.ID.String()),
			)
			return nil
		}

		if err := h.notifier.Notify(txCtx, eventType, order); err != nil {
			return fmt.Errorf("deliver notification: %w", err)
		}

		notification := &models.Notification{
			ID:      uuid.New(),
			OrderID: order.ID,
			UserID:  order.UserID,
			Channel: models.NotificationChannelEmail,
			Status:  models.NotificationStatusSent,
			Message: msg,
			SentAt:  time.Now().UTC(),
		}
		if err := h.notificationRepo.Create(txCtx, notification); err != nil {
			return fmt.Errorf("persist notification: %w", err)
		}

		return nil
	}

	if h.transactor != nil {
		return h.transactor.WithinTransaction(ctx, runUnit)
	}
	return runUnit(ctx)
}
