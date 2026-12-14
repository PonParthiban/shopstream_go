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

func TestUserEndpoints_RegisterLoginMe(t *testing.T) {
	router, _ := setupTestRouter()

	// 1. Register user
	regBody := `{"name":"Bob","email":"BOB@Example.com","password":"secretpassword123"}`
	regReq := httptest.NewRequest(http.MethodPost, "/api/users/register", bytes.NewBufferString(regBody))
	regReq.Header.Set("Content-Type", "application/json")
	regRec := httptest.NewRecorder()
	router.ServeHTTP(regRec, regReq)

	require.Equal(t, http.StatusCreated, regRec.Code)
	assert.NotContains(t, regRec.Body.String(), "password_hash")
	assert.NotContains(t, regRec.Body.String(), "secretpassword123")

	var regEnv struct {
		Success bool        `json:"success"`
		Data    models.User `json:"data"`
	}
	require.NoError(t, json.Unmarshal(regRec.Body.Bytes(), &regEnv))
	assert.True(t, regEnv.Success)
	assert.NotEqual(t, uuid.Nil, regEnv.Data.ID)
	assert.Equal(t, "bob@example.com", regEnv.Data.Email)

	// 2. Duplicate registration returns 409
	dupReq := httptest.NewRequest(http.MethodPost, "/api/users/register", bytes.NewBufferString(regBody))
	dupReq.Header.Set("Content-Type", "application/json")
	dupRec := httptest.NewRecorder()
	router.ServeHTTP(dupRec, dupReq)
	assert.Equal(t, http.StatusConflict, dupRec.Code)

	// 3. Invalid payload returns 422
	badRegReq := httptest.NewRequest(http.MethodPost, "/api/users/register", bytes.NewBufferString(`{"name":"Bob","email":"bad","password":"123"}`))
	badRegReq.Header.Set("Content-Type", "application/json")
	badRegRec := httptest.NewRecorder()
	router.ServeHTTP(badRegRec, badRegReq)
	assert.Equal(t, http.StatusUnprocessableEntity, badRegRec.Code)

	// 4. Login with wrong password returns 401
	wrongLoginReq := httptest.NewRequest(http.MethodPost, "/api/users/login", bytes.NewBufferString(`{"email":"bob@example.com","password":"wrong"}`))
	wrongLoginReq.Header.Set("Content-Type", "application/json")
	wrongLoginRec := httptest.NewRecorder()
	router.ServeHTTP(wrongLoginRec, wrongLoginReq)
	assert.Equal(t, http.StatusUnauthorized, wrongLoginRec.Code)

	// 5. Login with valid credentials returns token
	loginReq := httptest.NewRequest(http.MethodPost, "/api/users/login", bytes.NewBufferString(`{"email":"bob@example.com","password":"secretpassword123"}`))
	loginReq.Header.Set("Content-Type", "application/json")
	loginRec := httptest.NewRecorder()
	router.ServeHTTP(loginRec, loginReq)
	require.Equal(t, http.StatusOK, loginRec.Code)

	var loginEnv struct {
		Success bool                 `json:"success"`
		Data    models.LoginResponse `json:"data"`
	}
	require.NoError(t, json.Unmarshal(loginRec.Body.Bytes(), &loginEnv))
	assert.True(t, loginEnv.Success)
	assert.NotEmpty(t, loginEnv.Data.Token)
	assert.Equal(t, regEnv.Data.ID, loginEnv.Data.User.ID)

	// 6. GET /api/users/me without token -> 401
	unauthMeReq := httptest.NewRequest(http.MethodGet, "/api/users/me", nil)
	unauthMeRec := httptest.NewRecorder()
	router.ServeHTTP(unauthMeRec, unauthMeReq)
	assert.Equal(t, http.StatusUnauthorized, unauthMeRec.Code)

	// 7. GET /api/users/me with valid token -> 200
	meReq := httptest.NewRequest(http.MethodGet, "/api/users/me", nil)
	meReq.Header.Set("Authorization", "Bearer "+loginEnv.Data.Token)
	meRec := httptest.NewRecorder()
	router.ServeHTTP(meRec, meReq)
	require.Equal(t, http.StatusOK, meRec.Code)

	var meEnv struct {
		Success bool        `json:"success"`
		Data    models.User `json:"data"`
	}
	require.NoError(t, json.Unmarshal(meRec.Body.Bytes(), &meEnv))
	assert.Equal(t, regEnv.Data.ID, meEnv.Data.ID)
	assert.Equal(t, "bob@example.com", meEnv.Data.Email)
}
