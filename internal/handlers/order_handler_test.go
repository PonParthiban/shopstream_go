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

func TestOrderEndpoints_TransitionsOwnershipAndValidation(t *testing.T) {
	router, tokenSvc := setupTestRouter()

	userAToken := issueTestToken(t, tokenSvc)
	userBToken := issueTestToken(t, tokenSvc)

	// Create product with stock 10
	prodReq := httptest.NewRequest(http.MethodPost, "/api/products", bytes.NewBufferString(
		`{"name":"Router","price_cents":12000,"stock":10,"category":"Networking"}`,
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

	createOrder := func() models.Order {
		req := httptest.NewRequest(http.MethodPost, "/api/orders", bytes.NewBufferString(
			fmt.Sprintf(`{"items":[{"product_id":"%s","quantity":1}]}`, prodEnv.Data.ID),
		))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+userAToken)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		require.Equal(t, http.StatusCreated, rec.Code)

		var env struct {
			Data models.Order `json:"data"`
		}
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &env))
		return env.Data
	}

	postTransition := func(orderID, action, token string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, fmt.Sprintf("/api/orders/%s/%s", orderID, action), nil)
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		return rec
	}

	order1 := createOrder()

	// Unauthenticated -> 401
	assert.Equal(t, http.StatusUnauthorized, postTransition(order1.ID.String(), "pay", "").Code)

	// Invalid UUID -> 400
	assert.Equal(t, http.StatusBadRequest, postTransition("not-a-uuid", "pay", userAToken).Code)

	// User B cannot transition User A's order -> 404 (not 403)
	assert.Equal(t, http.StatusNotFound, postTransition(order1.ID.String(), "pay", userBToken).Code)
	assert.Equal(t, http.StatusNotFound, postTransition(order1.ID.String(), "ship", userBToken).Code)
	assert.Equal(t, http.StatusNotFound, postTransition(order1.ID.String(), "cancel", userBToken).Code)

	// Ship while pending -> 409 INVALID_ORDER_TRANSITION
	invalidShipRec := postTransition(order1.ID.String(), "ship", userAToken)
	assert.Equal(t, http.StatusConflict, invalidShipRec.Code)
	var errResp models.ErrorResponse
	require.NoError(t, json.Unmarshal(invalidShipRec.Body.Bytes(), &errResp))
	assert.Equal(t, "INVALID_ORDER_TRANSITION", errResp.Error.Code)

	// Pay -> 200 (paid)
	payRec := postTransition(order1.ID.String(), "pay", userAToken)
	require.Equal(t, http.StatusOK, payRec.Code)
	var payEnv struct {
		Success bool         `json:"success"`
		Data    models.Order `json:"data"`
	}
	require.NoError(t, json.Unmarshal(payRec.Body.Bytes(), &payEnv))
	assert.True(t, payEnv.Success)
	assert.Equal(t, models.OrderStatusPaid, payEnv.Data.Status)

	// Pay again -> 409
	assert.Equal(t, http.StatusConflict, postTransition(order1.ID.String(), "pay", userAToken).Code)

	// Ship -> 200 (shipped)
	shipRec := postTransition(order1.ID.String(), "ship", userAToken)
	require.Equal(t, http.StatusOK, shipRec.Code)
	var shipEnv struct {
		Data models.Order `json:"data"`
	}
	require.NoError(t, json.Unmarshal(shipRec.Body.Bytes(), &shipEnv))
	assert.Equal(t, models.OrderStatusShipped, shipEnv.Data.Status)

	// Terminal state shipped -> cancel returns 409
	assert.Equal(t, http.StatusConflict, postTransition(order1.ID.String(), "cancel", userAToken).Code)

	// Order 2: pending -> cancel -> 200, then pay -> 409
	order2 := createOrder()
	cancelRec := postTransition(order2.ID.String(), "cancel", userAToken)
	require.Equal(t, http.StatusOK, cancelRec.Code)
	var cancelEnv struct {
		Data models.Order `json:"data"`
	}
	require.NoError(t, json.Unmarshal(cancelRec.Body.Bytes(), &cancelEnv))
	assert.Equal(t, models.OrderStatusCancelled, cancelEnv.Data.Status)
	assert.Equal(t, http.StatusConflict, postTransition(order2.ID.String(), "pay", userAToken).Code)
}
