package models

// SuccessResponse is the standard JSON envelope for successful API responses.
type SuccessResponse struct {
	Success bool `json:"success"`
	Data    any  `json:"data"`
}

// ErrorResponse is the standard JSON envelope for failed API responses.
type ErrorResponse struct {
	Success bool      `json:"success"`
	Error   ErrorBody `json:"error"`
}

// ErrorBody carries a machine-readable error code and human-readable message.
type ErrorBody struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

const (
	DefaultPageLimit = 20
	MaxPageLimit     = 100
)

// Pagination holds validated limit and offset query parameters.
type Pagination struct {
	Limit  int
	Offset int
}
