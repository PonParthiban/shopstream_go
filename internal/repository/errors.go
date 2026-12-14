package repository

import "errors"

var (
	// ErrNotFound indicates the requested record does not exist.
	ErrNotFound = errors.New("record not found")
	// ErrConflict indicates a uniqueness or state conflict.
	ErrConflict = errors.New("record conflict")
	// ErrInsufficientStock indicates requested quantity exceeds available product stock.
	ErrInsufficientStock = errors.New("insufficient stock")
)
