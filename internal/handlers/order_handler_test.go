package handlers_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/PonParthiban/shopstream-go/internal/models"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestOrderEndpoints_FullFlowAndIsolation(t *testing.T) {
	router, tokenSvc := setupTestRouter()

	userAToken := issueTestToken(t, tokenSvc)
	userBToken := issueTestToken(t, tokenSvc)

	// Create a product as user A
	prodReq := httptest.NewRequest(http.MethodPost, "/api/products", bytes.NewBufferString(
		`{"name":"Monitor","description":"4K","price_cents":35000,"stock":4,"category":"Displays"}`,
	))
	prodReq.Header.Set("Content-Type", "application/json")
	prodReq.Header.Set("Authorization", "Bearer "+userAToken)
	prodRec := httptest.NewRecorder()
	router.ServeHTTP(prodRec, prodReq)
	require.Equal(t, http.StatusCreated, prodRec.Code)

	var prodEnv struct {
		Data models.Product `json:"data"`
	}
	require.NoError(t, json.Unmarshal(prodRec.Body.Bytes(), &prodEnv))
	productID := prodEnv.Data.ID

	// Unauthenticated order creation returns 401
	unauthReq := httptest.NewRequest(http.MethodPost, "/api/orders", bytes.NewBufferString(`{"items":[]}`))
	unauthReq.Header.Set("Content-Type", "application/json")
	unauthRec := httptest.NewRecorder()
	router.ServeHTTP(unauthRec, unauthReq)
	assert.Equal(t, http.StatusUnauthorized, unauthRec.Code)

	// User A places an order; even if client tries sending price fields, server uses 35000.
	orderPayload := fmt.Sprintf(`{"items":[{"product_id":"%s","quantity":2,"unit_price_cents":1}],"total_amount_cents":1}`, productID)
	createReq := httptest.NewRequest(http.MethodPost, "/api/orders", bytes.NewBufferString(orderPayload))
	createReq.Header.Set("Content-Type", "application/json")
	createReq.Header.Set("Authorization", "Bearer "+userAToken)
	createRec := httptest.NewRecorder()
	router.ServeHTTP(createRec, createReq)
	require.Equal(t, http.StatusCreated, createRec.Code)

	var orderEnv struct {
		Success bool         `json:"success"`
		Data    models.Order `json:"data"`
	}
	require.NoError(t, json.Unmarshal(createRec.Body.Bytes(), &orderEnv))
	assert.True(t, orderEnv.Success)
	assert.Equal(t, models.OrderStatusPending, orderEnv.Data.Status)
	assert.Equal(t, int64(70000), orderEnv.Data.TotalAmountCents)
	assert.Equal(t, int64(35000), orderEnv.Data.Items[0].UnitPriceCents)

	// User A lists orders -> sees 1 order
	listAReq := httptest.NewRequest(http.MethodGet, "/api/orders", nil)
	listAReq.Header.Set("Authorization", "Bearer "+userAToken)
	listARec := httptest.NewRecorder()
	router.ServeHTTP(listARec, listAReq)
	require.Equal(t, http.StatusOK, listARec.Code)
	var listAEnv struct {
		Data []models.Order `json:"data"`
	}
	require.NoError(t, json.Unmarshal(listARec.Body.Bytes(), &listAEnv))
	require.Len(t, listAEnv.Data, 1)

	// User B lists orders -> sees empty array []
	listBReq := httptest.NewRequest(http.MethodGet, "/api/orders", nil)
	listBReq.Header.Set("Authorization", "Bearer "+userBToken)
	listBRec := httptest.NewRecorder()
	router.ServeHTTP(listBRec, listBReq)
	require.Equal(t, http.StatusOK, listBRec.Code)
	assert.JSONEq(t, `{"success":true,"data":[]}`, listBRec.Body.String())

	// User B fetching User A's order returns 404 (not 403)
	getOtherReq := httptest.NewRequest(http.MethodGet, "/api/orders/"+orderEnv.Data.ID.String(), nil)
	getOtherReq.Header.Set("Authorization", "Bearer "+userBToken)
	getOtherRec := httptest.NewRecorder()
	router.ServeHTTP(getOtherRec, getOtherReq)
	assert.Equal(t, http.StatusNotFound, getOtherRec.Code)

	// User A fetching own order returns 200
	getOwnReq := httptest.NewRequest(http.MethodGet, "/api/orders/"+orderEnv.Data.ID.String(), nil)
	getOwnReq.Header.Set("Authorization", "Bearer "+userAToken)
	getOwnRec := httptest.NewRecorder()
	router.ServeHTTP(getOwnRec, getOwnReq)
	assert.Equal(t, http.StatusOK, getOwnRec.Code)

	// Ordering more than remaining stock (2 remaining, request 3) returns 409
	overReq := httptest.NewRequest(http.MethodPost, "/api/orders", bytes.NewBufferString(
		fmt.Sprintf(`{"items":[{"product_id":"%s","quantity":3}]}`, productID),
	))
	overReq.Header.Set("Content-Type", "application/json")
	overReq.Header.Set("Authorization", "Bearer "+userBToken)
	overRec := httptest.NewRecorder()
	router.ServeHTTP(overRec, overReq)
	assert.Equal(t, http.StatusConflict, overRec.Code)

	// Unknown product returns 404
	missingReq := httptest.NewRequest(http.MethodPost, "/api/orders", bytes.NewBufferString(
		fmt.Sprintf(`{"items":[{"product_id":"%s","quantity":1}]}`, uuid.New()),
	))
	missingReq.Header.Set("Content-Type", "application/json")
	missingReq.Header.Set("Authorization", "Bearer "+userBToken)
	missingRec := httptest.NewRecorder()
	router.ServeHTTP(missingRec, missingReq)
	assert.Equal(t, http.StatusNotFound, missingRec.Code)

	// Empty items returns 422
	emptyReq := httptest.NewRequest(http.MethodPost, "/api/orders", bytes.NewBufferString(`{"items":[]}`))
	emptyReq.Header.Set("Content-Type", "application/json")
	emptyReq.Header.Set("Authorization", "Bearer "+userBToken)
	emptyRec := httptest.NewRecorder()
	router.ServeHTTP(emptyRec, emptyReq)
	assert.Equal(t, http.StatusUnprocessableEntity, emptyRec.Code)
}
