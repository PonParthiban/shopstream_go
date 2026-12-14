package handlers

import (
	"errors"
	"net/http"
	"strconv"

	"github.com/PonParthiban/shopstream-go/internal/models"
	"github.com/PonParthiban/shopstream-go/internal/services"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
)

// RespondSuccess writes a standard success JSON envelope.
func RespondSuccess(c *gin.Context, status int, data any) {
	c.JSON(status, models.SuccessResponse{
		Success: true,
		Data:    data,
	})
}

// RespondError writes a standard error JSON envelope.
func RespondError(c *gin.Context, status int, code, message string) {
	c.JSON(status, models.ErrorResponse{
		Success: false,
		Error: models.ErrorBody{
			Code:    code,
			Message: message,
		},
	})
}

// HandleError maps typed service/domain errors to HTTP status codes and JSON error responses.
func HandleError(c *gin.Context, err error) {
	var domainErr *services.DomainError
	code := "INTERNAL_ERROR"
	message := "internal server error"
	if errors.As(err, &domainErr) {
		code = domainErr.Code
		message = domainErr.Message
	}

	switch {
	case errors.Is(err, services.ErrValidation):
		if code == "INTERNAL_ERROR" {
			code = "VALIDATION_ERROR"
			message = err.Error()
		}
		RespondError(c, http.StatusUnprocessableEntity, code, message)
	case errors.Is(err, services.ErrUnauthorized):
		if code == "INTERNAL_ERROR" {
			code = "UNAUTHORIZED"
			message = err.Error()
		}
		RespondError(c, http.StatusUnauthorized, code, message)
	case errors.Is(err, services.ErrNotFound):
		if code == "INTERNAL_ERROR" {
			code = "NOT_FOUND"
			message = err.Error()
		}
		RespondError(c, http.StatusNotFound, code, message)
	case errors.Is(err, services.ErrConflict), errors.Is(err, services.ErrInsufficientStock):
		if code == "INTERNAL_ERROR" {
			code = "CONFLICT"
			if errors.Is(err, services.ErrInsufficientStock) {
				code = "INSUFFICIENT_STOCK"
			}
			message = err.Error()
		}
		RespondError(c, http.StatusConflict, code, message)
	default:
		_ = c.Error(err)
		RespondError(c, http.StatusInternalServerError, "INTERNAL_ERROR", "internal server error")
	}
}

// ParseUUIDParam parses a required UUID path parameter and writes a 400 error if invalid.
func ParseUUIDParam(c *gin.Context, name string) (uuid.UUID, bool) {
	raw := c.Param(name)
	id, err := uuid.Parse(raw)
	if err != nil {
		RespondError(c, http.StatusBadRequest, "BAD_REQUEST", "invalid "+name+" UUID")
		return uuid.Nil, false
	}
	return id, true
}

// ParsePagination parses limit and offset query parameters with defaults and upper bounds.
func ParsePagination(c *gin.Context) (models.Pagination, bool) {
	pagination := models.Pagination{
		Limit:  models.DefaultPageLimit,
		Offset: 0,
	}

	if rawLimit, exists := c.GetQuery("limit"); exists {
		limit, err := strconv.Atoi(rawLimit)
		if err != nil || limit <= 0 {
			RespondError(c, http.StatusBadRequest, "BAD_REQUEST", "limit must be a positive integer")
			return models.Pagination{}, false
		}
		if limit > models.MaxPageLimit {
			limit = models.MaxPageLimit
		}
		pagination.Limit = limit
	}

	if rawOffset, exists := c.GetQuery("offset"); exists {
		offset, err := strconv.Atoi(rawOffset)
		if err != nil || offset < 0 {
			RespondError(c, http.StatusBadRequest, "BAD_REQUEST", "offset must be a non-negative integer")
			return models.Pagination{}, false
		}
		pagination.Offset = offset
	}

	return pagination, true
}
