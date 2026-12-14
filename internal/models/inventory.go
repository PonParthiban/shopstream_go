package models

import (
	"time"

	"github.com/google/uuid"
)

// InventoryStatus represents a product's current stock level.
type InventoryStatus struct {
	ProductID uuid.UUID `json:"product_id"`
	Stock     int       `json:"stock"`
	UpdatedAt time.Time `json:"updated_at"`
}

// UpdateInventoryRequest sets the absolute stock quantity for a product.
// A pointer is used so omitted/null quantity is rejected instead of defaulting to 0.
type UpdateInventoryRequest struct {
	Quantity *int `json:"quantity"`
}
