package handlers_test

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/PonParthiban/shopstream-go/internal/models"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestInventoryEndpoints(t *testing.T) {
	router, tokenSvc := setupTestRouter()
	token := issueTestToken(t, tokenSvc)

	// Create a product first
	createReq := httptest.NewRequest(http.MethodPost, "/api/products", bytes.NewBufferString(
		`{"name":"Webcam","price_cents":6900,"stock":15,"category":"Peripherals"}`,
	))
	createReq.Header.Set("Content-Type", "application/json")
	createReq.Header.Set("Authorization", "Bearer "+token)
	createRec := httptest.NewRecorder()
	router.ServeHTTP(createRec, createReq)
	require.Equal(t, http.StatusCreated, createRec.Code)

	var prodEnv struct {
		Data models.Product `json:"data"`
	}
	require.NoError(t, json.Unmarshal(createRec.Body.Bytes(), &prodEnv))
	productID := prodEnv.Data.ID.String()

	// Unauthenticated GET and PATCH return 401
	unauthGet := httptest.NewRequest(http.MethodGet, "/api/inventory/"+productID, nil)
	unauthGetRec := httptest.NewRecorder()
	router.ServeHTTP(unauthGetRec, unauthGet)
	assert.Equal(t, http.StatusUnauthorized, unauthGetRec.Code)

	unauthPatch := httptest.NewRequest(http.MethodPatch, "/api/inventory/"+productID, bytes.NewBufferString(`{"quantity":5}`))
	unauthPatch.Header.Set("Content-Type", "application/json")
	unauthPatchRec := httptest.NewRecorder()
	router.ServeHTTP(unauthPatchRec, unauthPatch)
	assert.Equal(t, http.StatusUnauthorized, unauthPatchRec.Code)

	// Authenticated GET inventory
	getReq := httptest.NewRequest(http.MethodGet, "/api/inventory/"+productID, nil)
	getReq.Header.Set("Authorization", "Bearer "+token)
	getRec := httptest.NewRecorder()
	router.ServeHTTP(getRec, getReq)
	require.Equal(t, http.StatusOK, getRec.Code)
	var getEnv struct {
		Success bool                   `json:"success"`
		Data    models.InventoryStatus `json:"data"`
	}
	require.NoError(t, json.Unmarshal(getRec.Body.Bytes(), &getEnv))
	assert.True(t, getEnv.Success)
	assert.Equal(t, 15, getEnv.Data.Stock)

	// Authenticated PATCH sets absolute stock to 0
	patchZeroReq := httptest.NewRequest(http.MethodPatch, "/api/inventory/"+productID, bytes.NewBufferString(`{"quantity":0}`))
	patchZeroReq.Header.Set("Content-Type", "application/json")
	patchZeroReq.Header.Set("Authorization", "Bearer "+token)
	patchZeroRec := httptest.NewRecorder()
	router.ServeHTTP(patchZeroRec, patchZeroReq)
	require.Equal(t, http.StatusOK, patchZeroRec.Code)
	var patchEnv struct {
		Data models.InventoryStatus `json:"data"`
	}
	require.NoError(t, json.Unmarshal(patchZeroRec.Body.Bytes(), &patchEnv))
	assert.Equal(t, 0, patchEnv.Data.Stock)

	// Negative quantity -> 422
	negReq := httptest.NewRequest(http.MethodPatch, "/api/inventory/"+productID, bytes.NewBufferString(`{"quantity":-3}`))
	negReq.Header.Set("Content-Type", "application/json")
	negReq.Header.Set("Authorization", "Bearer "+token)
	negRec := httptest.NewRecorder()
	router.ServeHTTP(negRec, negReq)
	assert.Equal(t, http.StatusUnprocessableEntity, negRec.Code)

	// Missing quantity field -> 422
	missingFieldReq := httptest.NewRequest(http.MethodPatch, "/api/inventory/"+productID, bytes.NewBufferString(`{}`))
	missingFieldReq.Header.Set("Content-Type", "application/json")
	missingFieldReq.Header.Set("Authorization", "Bearer "+token)
	missingFieldRec := httptest.NewRecorder()
	router.ServeHTTP(missingFieldRec, missingFieldReq)
	assert.Equal(t, http.StatusUnprocessableEntity, missingFieldRec.Code)

	// Non-integer quantity -> 400
	floatReq := httptest.NewRequest(http.MethodPatch, "/api/inventory/"+productID, bytes.NewBufferString(`{"quantity":2.5}`))
	floatReq.Header.Set("Content-Type", "application/json")
	floatReq.Header.Set("Authorization", "Bearer "+token)
	floatRec := httptest.NewRecorder()
	router.ServeHTTP(floatRec, floatReq)
	assert.Equal(t, http.StatusBadRequest, floatRec.Code)

	// Unknown product -> 404
	unknownID := uuid.NewString()
	notFoundGet := httptest.NewRequest(http.MethodGet, "/api/inventory/"+unknownID, nil)
	notFoundGet.Header.Set("Authorization", "Bearer "+token)
	notFoundGetRec := httptest.NewRecorder()
	router.ServeHTTP(notFoundGetRec, notFoundGet)
	assert.Equal(t, http.StatusNotFound, notFoundGetRec.Code)

	notFoundPatch := httptest.NewRequest(http.MethodPatch, "/api/inventory/"+unknownID, bytes.NewBufferString(`{"quantity":10}`))
	notFoundPatch.Header.Set("Content-Type", "application/json")
	notFoundPatch.Header.Set("Authorization", "Bearer "+token)
	notFoundPatchRec := httptest.NewRecorder()
	router.ServeHTTP(notFoundPatchRec, notFoundPatch)
	assert.Equal(t, http.StatusNotFound, notFoundPatchRec.Code)
}
