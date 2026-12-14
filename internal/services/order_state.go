package services

import (
	"fmt"

	"github.com/PonParthiban/shopstream-go/internal/models"
)

type transitionRule struct {
	from models.OrderStatus
	to   models.OrderStatus
}

// validOrderTransitions defines the strict order lifecycle state machine.
// Paid -> Cancelled is permitted to model pre-shipment cancellations (refund execution is out of scope).
// Shipped and Cancelled are terminal states with no outgoing transitions.
var validOrderTransitions = map[transitionRule]string{
	{from: models.OrderStatusPending, to: models.OrderStatusPaid}:      models.OutboxEventOrderPaid,
	{from: models.OrderStatusPending, to: models.OrderStatusCancelled}: models.OutboxEventOrderCancelled,
	{from: models.OrderStatusPaid, to: models.OrderStatusShipped}:      models.OutboxEventOrderShipped,
	{from: models.OrderStatusPaid, to: models.OrderStatusCancelled}:    models.OutboxEventOrderCancelled,
}

// ValidateOrderTransition checks whether transitioning from -> to is permitted and returns
// the corresponding outbox event_type, or a typed Conflict error if disallowed.
func ValidateOrderTransition(from, to models.OrderStatus) (string, error) {
	eventType, ok := validOrderTransitions[transitionRule{from: from, to: to}]
	if !ok {
		return "", NewConflictError(
			"INVALID_ORDER_TRANSITION",
			fmt.Sprintf("cannot transition order from %q to %q", from, to),
		)
	}
	return eventType, nil
}
