package testharness

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/PonParthiban/shopstream-go/internal/analytics"
	"github.com/PonParthiban/shopstream-go/internal/models"
	"github.com/PonParthiban/shopstream-go/internal/outbox"
	"github.com/PonParthiban/shopstream-go/internal/repository"
	"github.com/PonParthiban/shopstream-go/migrations"
	"github.com/golang-migrate/migrate/v4"
	_ "github.com/golang-migrate/migrate/v4/database/pgx/v5"
	"github.com/golang-migrate/migrate/v4/source/iofs"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	DefaultDatabaseURL     = "postgres://shopstream:shopstream_dev_password@localhost:5433/shopstream?sslmode=disable"
	DefaultRedpandaBrokers = "localhost:19092"
	DefaultClickHouseAddr  = "localhost:19000"
	DefaultClickHouseDB    = "shopstream_analytics"
	DefaultClickHouseUser  = "shopstream"
	DefaultClickHousePass  = "shopstream_dev_password"
	DefaultJWTSecret       = "e2e-harness-jwt-secret-at-least-32-characters"
)

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type managedProc struct {
	name   string
	cmd    *exec.Cmd
	logs   *syncBuffer
	doneCh chan error
}

// Config holds infrastructure connection settings for the full-stack harness.
type Config struct {
	RepoRoot        string
	DatabaseURL     string
	RedpandaBrokers string
	ClickHouseAddr  string
	ClickHouseDB    string
	ClickHouseUser  string
	ClickHousePass  string
}

// LoadConfigFromEnv resolves integration infrastructure endpoints with local Docker defaults.
func LoadConfigFromEnv(repoRoot string) Config {
	dbURL := strings.TrimSpace(os.Getenv("TEST_DATABASE_URL"))
	if dbURL == "" {
		dbURL = strings.TrimSpace(os.Getenv("DATABASE_URL"))
	}
	if dbURL == "" {
		dbURL = DefaultDatabaseURL
	}

	brokers := strings.TrimSpace(os.Getenv("REDPANDA_BROKERS"))
	if brokers == "" {
		brokers = DefaultRedpandaBrokers
	}

	chAddr := strings.TrimSpace(os.Getenv("CLICKHOUSE_ADDR"))
	if chAddr == "" {
		chAddr = DefaultClickHouseAddr
	}
	chDB := strings.TrimSpace(os.Getenv("CLICKHOUSE_DB"))
	if chDB == "" {
		chDB = DefaultClickHouseDB
	}
	chUser := strings.TrimSpace(os.Getenv("CLICKHOUSE_USER"))
	if chUser == "" {
		chUser = DefaultClickHouseUser
	}
	chPass := strings.TrimSpace(os.Getenv("CLICKHOUSE_PASSWORD"))
	if chPass == "" {
		chPass = DefaultClickHousePass
	}

	return Config{
		RepoRoot:        repoRoot,
		DatabaseURL:     dbURL,
		RedpandaBrokers: brokers,
		ClickHouseAddr:  chAddr,
		ClickHouseDB:    chDB,
		ClickHouseUser:  chUser,
		ClickHousePass:  chPass,
	}
}

// Harness builds and supervises real cmd/api, cmd/notifier, and cmd/analytics subprocesses
// against the running Docker stack (Postgres, Redpanda, ClickHouse).
type Harness struct {
	t          *testing.T
	cfg        Config
	binDir     string
	apiBin     string
	notifBin   string
	analytBin  string
	apiPort    string
	httpClient *http.Client

	PGPool *pgxpool.Pool
	CHConn driver.Conn

	mu        sync.Mutex
	apiProc   *managedProc
	notifProc *managedProc
	analProc  *managedProc
}

// New builds all three binaries into a temporary directory, resets Postgres, Redpanda, and ClickHouse
// state, and registers cleanup to terminate all subprocesses when the test finishes.
func New(t *testing.T, repoRoot string) *Harness {
	t.Helper()

	if os.Getenv("INTEGRATION_TESTS") != "true" {
		t.Skip("skipping full-stack integration test; set INTEGRATION_TESTS=true (and run `make stack-up`)")
	}

	cfg := LoadConfigFromEnv(repoRoot)
	binDir := t.TempDir()

	h := &Harness{
		t:          t,
		cfg:        cfg,
		binDir:     binDir,
		apiBin:     filepath.Join(binDir, "shopstream-api"),
		notifBin:   filepath.Join(binDir, "shopstream-notifier"),
		analytBin:  filepath.Join(binDir, "shopstream-analytics"),
		apiPort:    allocateFreePort(t),
		httpClient: &http.Client{Timeout: 10 * time.Second},
	}

	h.buildBinary("./cmd/api", h.apiBin)
	h.buildBinary("./cmd/notifier", h.notifBin)
	h.buildBinary("./cmd/analytics", h.analytBin)

	h.connectStores()
	h.ResetState()

	t.Cleanup(func() {
		if h.t.Failed() {
			h.dumpLogs()
		}
		h.StopAll()
		if h.CHConn != nil {
			_ = h.CHConn.Close()
		}
		if h.PGPool != nil {
			h.PGPool.Close()
		}
	})

	return h
}

func (h *Harness) buildBinary(pkg, output string) {
	h.t.Helper()
	cmd := exec.Command("go", "build", "-o", output, pkg)
	cmd.Dir = h.cfg.RepoRoot
	out, err := cmd.CombinedOutput()
	require.NoError(h.t, err, "build %s failed:\n%s", pkg, string(out))
}

func (h *Harness) connectStores() {
	h.t.Helper()
	ctx := context.Background()

	// 1. Apply Postgres migrations and open pool.
	sourceDriver, err := iofs.New(migrations.FS, ".")
	require.NoError(h.t, err)
	migrateURL := strings.Replace(strings.Replace(h.cfg.DatabaseURL, "postgresql://", "pgx5://", 1), "postgres://", "pgx5://", 1)
	m, err := migrate.NewWithSourceInstance("iofs", sourceDriver, migrateURL)
	require.NoError(h.t, err)
	if err := m.Up(); err != nil && !errors.Is(err, migrate.ErrNoChange) {
		_, _ = m.Close()
		require.NoError(h.t, err)
	}
	_, _ = m.Close()

	h.PGPool, err = repository.NewPGXPool(ctx, h.cfg.DatabaseURL)
	require.NoError(h.t, err)

	// 2. Open ClickHouse native connection and ensure schema.
	h.CHConn, err = clickhouse.Open(&clickhouse.Options{
		Addr: []string{h.cfg.ClickHouseAddr},
		Auth: clickhouse.Auth{
			Database: h.cfg.ClickHouseDB,
			Username: h.cfg.ClickHouseUser,
			Password: h.cfg.ClickHousePass,
		},
		DialTimeout: 5 * time.Second,
	})
	require.NoError(h.t, err)
	require.NoError(h.t, h.CHConn.Ping(ctx))
	require.NoError(h.t, analytics.EnsureSchema(ctx, h.CHConn.Exec))
}

// ResetState truncates Postgres and ClickHouse tables and recreates the Redpanda topic & consumer groups
// so every scenario starts from a clean slate using the real default topic/groups.
func (h *Harness) ResetState() {
	h.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	_, err := h.PGPool.Exec(ctx, "TRUNCATE TABLE notifications, processed_events, outbox_events, order_items, orders, products, users CASCADE")
	require.NoError(h.t, err)

	require.NoError(h.t, h.CHConn.Exec(ctx, "TRUNCATE TABLE IF EXISTS shopstream_analytics.order_item_events"))

	brokers := strings.Split(h.cfg.RedpandaBrokers, ",")
	for i := range brokers {
		brokers[i] = strings.TrimSpace(brokers[i])
	}
	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	require.NoError(h.t, err)
	defer client.Close()

	admin := kadm.NewClient(client)
	_, _ = admin.DeleteGroups(ctx, "shopstream-notifications", "shopstream-analytics")
	_, _ = admin.DeleteTopics(ctx, outbox.TopicOrdersCreated)

	require.Eventually(h.t, func() bool {
		resp, err := admin.CreateTopics(ctx, 1, 1, nil, outbox.TopicOrdersCreated)
		if err != nil {
			return false
		}
		for _, r := range resp {
			if r.Err != nil && !errors.Is(r.Err, kerr.TopicAlreadyExists) {
				return false
			}
		}
		return true
	}, 10*time.Second, 200*time.Millisecond, "recreating %s topic failed", outbox.TopicOrdersCreated)
}

func (h *Harness) baseEnv() []string {
	return []string{
		"PATH=" + os.Getenv("PATH"),
		"HOME=" + os.Getenv("HOME"),
		"PORT=" + h.apiPort,
		"GIN_MODE=release",
		"DATABASE_URL=" + h.cfg.DatabaseURL,
		"REDPANDA_BROKERS=" + h.cfg.RedpandaBrokers,
		"JWT_SECRET=" + DefaultJWTSecret,
		"JWT_EXPIRY=1h",
		"OUTBOX_POLL_INTERVAL=100ms",
		"CLICKHOUSE_ADDR=" + h.cfg.ClickHouseAddr,
		"CLICKHOUSE_DB=" + h.cfg.ClickHouseDB,
		"CLICKHOUSE_USER=" + h.cfg.ClickHouseUser,
		"CLICKHOUSE_PASSWORD=" + h.cfg.ClickHousePass,
		"ANALYTICS_BATCH_SIZE=5",
		"ANALYTICS_BATCH_INTERVAL=250ms",
		"SHUTDOWN_TIMEOUT=5s",
	}
}

// StartAll launches cmd/api, cmd/notifier, and cmd/analytics and waits until all three are ready.
func (h *Harness) StartAll() {
	h.t.Helper()
	h.StartAPI()
	h.StartNotifier()
	h.StartAnalytics()
}

// StopAll gracefully stops all running subprocesses via SIGTERM.
func (h *Harness) StopAll() {
	h.StopAPI()
	h.StopNotifier()
	h.StopAnalytics()
}

// StartAPI launches cmd/api and waits for GET /health to return 200.
func (h *Harness) StartAPI() {
	h.t.Helper()
	h.mu.Lock()
	if h.apiProc != nil {
		h.mu.Unlock()
		return
	}
	proc := h.launch("api", h.apiBin)
	h.apiProc = proc
	h.mu.Unlock()

	require.Eventually(h.t, func() bool {
		select {
		case err := <-proc.doneCh:
			h.t.Fatalf("cmd/api exited prematurely (%v):\n%s", err, proc.logs.String())
		default:
		}
		resp, err := h.httpClient.Get(h.BaseURL() + "/health")
		if err != nil {
			return false
		}
		_ = resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	}, 15*time.Second, 100*time.Millisecond, "cmd/api did not become healthy:\n%s", proc.logs.String())
}

// StartNotifier launches cmd/notifier and waits until it logs readiness.
func (h *Harness) StartNotifier() {
	h.t.Helper()
	h.mu.Lock()
	if h.notifProc != nil {
		h.mu.Unlock()
		return
	}
	proc := h.launch("notifier", h.notifBin)
	h.notifProc = proc
	h.mu.Unlock()

	h.waitForLog(proc, "notification consumer started")
}

// StartAnalytics launches cmd/analytics and waits until it logs readiness.
func (h *Harness) StartAnalytics() {
	h.t.Helper()
	h.mu.Lock()
	if h.analProc != nil {
		h.mu.Unlock()
		return
	}
	proc := h.launch("analytics", h.analytBin)
	h.analProc = proc
	h.mu.Unlock()

	h.waitForLog(proc, "analytics consumer started")
}

// StopAPI sends SIGTERM to cmd/api and asserts clean exit.
func (h *Harness) StopAPI() {
	h.mu.Lock()
	proc := h.apiProc
	h.apiProc = nil
	h.mu.Unlock()
	h.stopProc(proc)
}

// StopNotifier sends SIGTERM to cmd/notifier and asserts clean exit.
func (h *Harness) StopNotifier() {
	h.mu.Lock()
	proc := h.notifProc
	h.notifProc = nil
	h.mu.Unlock()
	h.stopProc(proc)
}

// StopAnalytics sends SIGTERM to cmd/analytics and asserts clean exit.
func (h *Harness) StopAnalytics() {
	h.mu.Lock()
	proc := h.analProc
	h.analProc = nil
	h.mu.Unlock()
	h.stopProc(proc)
}

func (h *Harness) launch(name, bin string) *managedProc {
	h.t.Helper()
	logs := &syncBuffer{}
	cmd := exec.Command(bin)
	cmd.Env = h.baseEnv()
	cmd.Stdout = logs
	cmd.Stderr = logs
	require.NoError(h.t, cmd.Start(), "failed to start %s", name)

	doneCh := make(chan error, 1)
	go func() {
		doneCh <- cmd.Wait()
	}()

	return &managedProc{
		name:   name,
		cmd:    cmd,
		logs:   logs,
		doneCh: doneCh,
	}
}

func (h *Harness) waitForLog(proc *managedProc, needle string) {
	h.t.Helper()
	require.Eventually(h.t, func() bool {
		select {
		case err := <-proc.doneCh:
			h.t.Fatalf("%s exited prematurely (%v):\n%s", proc.name, err, proc.logs.String())
		default:
		}
		return strings.Contains(proc.logs.String(), needle)
	}, 15*time.Second, 100*time.Millisecond, "%s did not log %q:\n%s", proc.name, needle, proc.logs.String())
}

func (h *Harness) stopProc(proc *managedProc) {
	if proc == nil {
		return
	}
	if err := proc.cmd.Process.Signal(syscall.SIGTERM); err != nil && !errors.Is(err, os.ErrProcessDone) {
		h.t.Errorf("signal SIGTERM %s: %v", proc.name, err)
	}
	select {
	case err := <-proc.doneCh:
		if err != nil {
			h.t.Errorf("%s exited with error on SIGTERM: %v\nlogs:\n%s", proc.name, err, proc.logs.String())
		}
	case <-time.After(10 * time.Second):
		_ = proc.cmd.Process.Kill()
		h.t.Errorf("%s timed out shutting down after SIGTERM\nlogs:\n%s", proc.name, proc.logs.String())
	}
}

func (h *Harness) dumpLogs() {
	h.mu.Lock()
	procs := []*managedProc{h.apiProc, h.notifProc, h.analProc}
	h.mu.Unlock()
	for _, p := range procs {
		if p != nil {
			h.t.Logf("=== %s logs ===\n%s", p.name, p.logs.String())
		}
	}
}

// BaseURL returns the base HTTP URL for the running cmd/api subprocess.
func (h *Harness) BaseURL() string {
	return "http://127.0.0.1:" + h.apiPort
}

// RegisterAndLogin registers a user and returns their UUID and JWT bearer token.
func (h *Harness) RegisterAndLogin(name, email, password string) (uuid.UUID, string) {
	h.t.Helper()
	regBody, _ := json.Marshal(models.RegisterUserRequest{Name: name, Email: email, Password: password})
	resp := h.doJSON(http.MethodPost, "/api/users/register", "", regBody, http.StatusCreated)
	var regEnv struct {
		Data models.User `json:"data"`
	}
	require.NoError(h.t, json.Unmarshal(resp, &regEnv))

	loginBody, _ := json.Marshal(models.LoginRequest{Email: email, Password: password})
	loginResp := h.doJSON(http.MethodPost, "/api/users/login", "", loginBody, http.StatusOK)
	var loginEnv struct {
		Data models.LoginResponse `json:"data"`
	}
	require.NoError(h.t, json.Unmarshal(loginResp, &loginEnv))
	return regEnv.Data.ID, loginEnv.Data.Token
}

// CreateProduct creates a product via POST /api/products.
func (h *Harness) CreateProduct(token, name string, priceCents int64, stock int, category string) models.Product {
	h.t.Helper()
	body, _ := json.Marshal(models.CreateProductRequest{
		Name:        name,
		Description: "E2E test product",
		PriceCents:  priceCents,
		Stock:       stock,
		Category:    category,
	})
	resp := h.doJSON(http.MethodPost, "/api/products", token, body, http.StatusCreated)
	var env struct {
		Data models.Product `json:"data"`
	}
	require.NoError(h.t, json.Unmarshal(resp, &env))
	return env.Data
}

// GetProduct retrieves a product via GET /api/products/:id.
func (h *Harness) GetProduct(productID uuid.UUID) models.Product {
	h.t.Helper()
	resp := h.doJSON(http.MethodGet, "/api/products/"+productID.String(), "", nil, http.StatusOK)
	var env struct {
		Data models.Product `json:"data"`
	}
	require.NoError(h.t, json.Unmarshal(resp, &env))
	return env.Data
}

// CreateOrder creates an order via POST /api/orders.
func (h *Harness) CreateOrder(token string, items []models.OrderItemRequest) models.Order {
	h.t.Helper()
	body, _ := json.Marshal(models.CreateOrderRequest{Items: items})
	resp := h.doJSON(http.MethodPost, "/api/orders", token, body, http.StatusCreated)
	var env struct {
		Data models.Order `json:"data"`
	}
	require.NoError(h.t, json.Unmarshal(resp, &env))
	return env.Data
}

// TransitionOrder calls POST /api/orders/:id/{pay|ship|cancel}.
func (h *Harness) TransitionOrder(token string, orderID uuid.UUID, action string) models.Order {
	h.t.Helper()
	resp := h.doJSON(http.MethodPost, fmt.Sprintf("/api/orders/%s/%s", orderID, action), token, nil, http.StatusOK)
	var env struct {
		Data models.Order `json:"data"`
	}
	require.NoError(h.t, json.Unmarshal(resp, &env))
	return env.Data
}

// GetNotifications fetches authenticated user's notifications via GET /api/notifications.
func (h *Harness) GetNotifications(token string) []models.Notification {
	h.t.Helper()
	resp := h.doJSON(http.MethodGet, "/api/notifications?limit=100&offset=0", token, nil, http.StatusOK)
	var env struct {
		Data []models.Notification `json:"data"`
	}
	require.NoError(h.t, json.Unmarshal(resp, &env))
	return env.Data
}

// RawDo executes an HTTP request against the running API and returns status code and body.
func (h *Harness) RawDo(method, path, token string, body []byte) (int, []byte, error) {
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequest(method, h.BaseURL()+path, reader)
	if err != nil {
		return 0, nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := h.httpClient.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	respBody, err := io.ReadAll(resp.Body)
	return resp.StatusCode, respBody, err
}

func (h *Harness) doJSON(method, path, token string, body []byte, wantStatus int) []byte {
	h.t.Helper()
	status, respBody, err := h.RawDo(method, path, token, body)
	require.NoError(h.t, err, "%s %s failed", method, path)
	require.Equal(h.t, wantStatus, status, "%s %s unexpected status %d: %s", method, path, status, string(respBody))
	return respBody
}

func allocateFreePort(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := fmt.Sprintf("%d", ln.Addr().(*net.TCPAddr).Port)
	_ = ln.Close()
	return port
}
