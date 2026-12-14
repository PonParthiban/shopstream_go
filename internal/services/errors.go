package services

import "errors"

var (
	// ErrNotFound indicates the requested domain entity does not exist.
	ErrNotFound = errors.New("resource not found")
	// ErrConflict indicates a uniqueness or state conflict (e.g., duplicate email).
	ErrConflict = errors.New("resource conflict")
	// ErrUnauthorized indicates missing or invalid authentication credentials.
	ErrUnauthorized = errors.New("unauthorized")
	// ErrInsufficientStock indicates requested order quantity exceeds available inventory.
	ErrInsufficientStock = errors.New("insufficient stock")
	// ErrValidation indicates semantic input validation failure.
	ErrValidation = errors.New("validation error")
)

// DomainError wraps a sentinel error with an API error code and safe client message.
type DomainError struct {
	Err     error
	Code    string
	Message string
}

func (e *DomainError) Error() string {
	return e.Message
}

func (e *DomainError) Unwrap() error {
	return e.Err
}

// NewValidationError creates a typed validation error.
func NewValidationError(message string) error {
	return &DomainError{
		Err:     ErrValidation,
		Code:    "VALIDATION_ERROR",
		Message: message,
	}
}

// NewNotFoundError creates a typed not-found error.
func NewNotFoundError(message string) error {
	return &DomainError{
		Err:     ErrNotFound,
		Code:    "NOT_FOUND",
		Message: message,
	}
}

// NewConflictError creates a typed conflict error.
func NewConflictError(code, message string) error {
	return &DomainError{
		Err:     ErrConflict,
		Code:    code,
		Message: message,
	}
}

// NewUnauthorizedError creates a typed authentication error.
func NewUnauthorizedError(message string) error {
	return &DomainError{
		Err:     ErrUnauthorized,
		Code:    "UNAUTHORIZED",
		Message: message,
	}
}

// NewInsufficientStockError creates a typed insufficient-stock error.
func NewInsufficientStockError(message string) error {
	return &DomainError{
		Err:     ErrInsufficientStock,
		Code:    "INSUFFICIENT_STOCK",
		Message: message,
	}
}
