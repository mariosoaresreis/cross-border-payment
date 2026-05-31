package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"math/big"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/thunes/payment-routing/internal/api"
	"github.com/thunes/payment-routing/internal/corridor"
	"github.com/thunes/payment-routing/internal/fx"
	"github.com/thunes/payment-routing/internal/payment"
	"github.com/thunes/payment-routing/internal/platform/circuitbreaker"
	"github.com/thunes/payment-routing/internal/platform/idempotency"
	"github.com/thunes/payment-routing/internal/saga"
)

// ---------------------------------------------------------------------------
// Minimal in-memory stores for handler tests
// ---------------------------------------------------------------------------

type inMemPaymentStore struct {
	payments map[payment.ID]*payment.Payment
}

func newInMemPaymentStore() *inMemPaymentStore {
	return &inMemPaymentStore{payments: make(map[payment.ID]*payment.Payment)}
}

func (s *inMemPaymentStore) Save(_ context.Context, p *payment.Payment) error {
	s.payments[p.ID] = p
	return nil
}
func (s *inMemPaymentStore) Update(_ context.Context, p *payment.Payment) error {
	s.payments[p.ID] = p
	return nil
}
func (s *inMemPaymentStore) Get(_ context.Context, id payment.ID) (*payment.Payment, error) {
	if p, ok := s.payments[id]; ok {
		return p, nil
	}
	return nil, payment.ErrNotFound
}

type inMemCorridorStore struct{ list []*corridor.Corridor }

func (s *inMemCorridorStore) ListActive(_ context.Context) ([]*corridor.Corridor, error) {
	return s.list, nil
}

type acceptAllCompliance struct{}

func (acceptAllCompliance) Check(_ context.Context, _ *payment.Payment) error { return nil }

type fixedRateProvider struct{ rate *big.Rat }

func (f *fixedRateProvider) Rate(_ context.Context, _, _ string) (*big.Rat, error) {
	return f.rate, nil
}

type inMemLedger struct{}

func (inMemLedger) Debit(_ context.Context, id string, _ *big.Rat, _ string) (string, error) {
	return "entry-" + id, nil
}
func (inMemLedger) Credit(_ context.Context, id string, _ *big.Rat, _ string) (string, error) {
	return "entry-" + id, nil
}
func (inMemLedger) Reverse(_ context.Context, _ string) error { return nil }

type inMemOutbox struct{}

func (inMemOutbox) Publish(_ context.Context, _ saga.OutboxEvent) error { return nil }

type stubRailClient struct{}

func (stubRailClient) Execute(_ context.Context, _ saga.RailRequest) (*saga.RailResult, error) {
	return &saga.RailResult{RailRef: "stub-ref", SettledAt: time.Now()}, nil
}
func (stubRailClient) Refund(_ context.Context, _ string, _ *big.Rat, _ string) error { return nil }

// mockPaymentStore for controlling Get behaviour.
type mockGetPaymentStore struct {
	mock.Mock
	*inMemPaymentStore
}

func (m *mockGetPaymentStore) Get(ctx context.Context, id payment.ID) (*payment.Payment, error) {
	args := m.Called(ctx, id)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(*payment.Payment), args.Error(1)
}

// ---------------------------------------------------------------------------
// Test helpers
// ---------------------------------------------------------------------------

func newTestRedis(t *testing.T) redis.UniversalClient {
	t.Helper()
	mr := miniredis.RunT(t)
	return redis.NewClient(&redis.Options{Addr: mr.Addr()})
}

func usdKesTestCorridor() *corridor.Corridor {
	return &corridor.Corridor{
		ID: "usd-kes-mpesa", FromCountry: "US", ToCountry: "KE",
		FromCurrency: "USD", ToCurrency: "KES",
		Rail: corridor.RailMPesa, FeeFlat: 1.0, FeeBps: 50,
		MedianTTFSec: 60, SuccessRate7d: 0.97, PrefundBalance: 200_000,
	}
}

// newTestHandler builds a handler wired with real (fast) in-process dependencies.
func newTestHandler(t *testing.T, rdb redis.UniversalClient) (http.Handler, *inMemPaymentStore) {
	t.Helper()
	ps := newInMemPaymentStore()
	cs := &inMemCorridorStore{list: []*corridor.Corridor{usdKesTestCorridor()}}

	orch := saga.NewOrchestrator(
		ps, cs,
		fx.NewService(rdb),
		map[corridor.Rail]saga.RailClient{corridor.RailMPesa: stubRailClient{}},
		inMemLedger{},
		inMemOutbox{},
		acceptAllCompliance{},
		&fixedRateProvider{rate: new(big.Rat).SetInt64(130)},
		circuitbreaker.NewRegistry(circuitbreaker.DefaultConfig()),
		zerolog.Nop(),
	)
	idem := idempotency.NewStore(rdb)
	h := api.NewHandler(orch, idem, ps, zerolog.Nop())
	return h.Routes(), ps
}

func submitBody(senderCountry, receiverCountry, amount, srcCurrency, tgtCurrency string) *bytes.Buffer {
	b, _ := json.Marshal(map[string]string{
		"sender_country":   senderCountry,
		"receiver_country": receiverCountry,
		"source_amount":    amount,
		"source_currency":  srcCurrency,
		"target_currency":  tgtCurrency,
	})
	return bytes.NewBuffer(b)
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

func TestHandler_Submit_MissingIdempotencyKey(t *testing.T) {
	rdb := newTestRedis(t)
	router, _ := newTestHandler(t, rdb)

	req := httptest.NewRequest(http.MethodPost, "/v1/payments",
		submitBody("US", "KE", "100", "USD", "KES"))
	req.Header.Set("Content-Type", "application/json")
	// No Idempotency-Key header.

	rr := httptest.NewRecorder()
	router.ServeHTTP(rr, req)

	assert.Equal(t, http.StatusBadRequest, rr.Code)
	var resp map[string]string
	require.NoError(t, json.NewDecoder(rr.Body).Decode(&resp))
	assert.Contains(t, resp["error"], "Idempotency-Key")
}

func TestHandler_Submit_InvalidJSON(t *testing.T) {
	rdb := newTestRedis(t)
	router, _ := newTestHandler(t, rdb)

	req := httptest.NewRequest(http.MethodPost, "/v1/payments",
		bytes.NewBufferString("{invalid json"))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", "key-bad-json")

	rr := httptest.NewRecorder()
	router.ServeHTTP(rr, req)

	assert.Equal(t, http.StatusBadRequest, rr.Code)
}

func TestHandler_Submit_InvalidAmount(t *testing.T) {
	rdb := newTestRedis(t)
	router, _ := newTestHandler(t, rdb)

	req := httptest.NewRequest(http.MethodPost, "/v1/payments",
		submitBody("US", "KE", "not-a-number", "USD", "KES"))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", "key-bad-amount")

	rr := httptest.NewRecorder()
	router.ServeHTTP(rr, req)

	assert.Equal(t, http.StatusBadRequest, rr.Code)
}

func TestHandler_Submit_HappyPath(t *testing.T) {
	rdb := newTestRedis(t)
	router, _ := newTestHandler(t, rdb)

	req := httptest.NewRequest(http.MethodPost, "/v1/payments",
		submitBody("US", "KE", "100", "USD", "KES"))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", "key-happy-1")

	rr := httptest.NewRecorder()
	router.ServeHTTP(rr, req)

	assert.Equal(t, http.StatusCreated, rr.Code)
	var resp map[string]interface{}
	require.NoError(t, json.NewDecoder(rr.Body).Decode(&resp))
	assert.Equal(t, "SETTLED", resp["status"])
	assert.NotEmpty(t, resp["id"])
}

func TestHandler_Submit_IdempotentReplay(t *testing.T) {
	rdb := newTestRedis(t)
	router, _ := newTestHandler(t, rdb)

	makeReq := func() *http.Request {
		req := httptest.NewRequest(http.MethodPost, "/v1/payments",
			submitBody("US", "KE", "100", "USD", "KES"))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", "key-replay-1")
		return req
	}

	// First call → processes.
	rr1 := httptest.NewRecorder()
	router.ServeHTTP(rr1, makeReq())
	require.Equal(t, http.StatusCreated, rr1.Code)

	// Second call → replay from cache.
	rr2 := httptest.NewRecorder()
	router.ServeHTTP(rr2, makeReq())
	require.Equal(t, http.StatusCreated, rr2.Code)
	assert.Equal(t, "true", rr2.Header().Get("X-Idempotent-Replay"))

	// Both responses should carry the same payment ID.
	var r1, r2 map[string]interface{}
	_ = json.NewDecoder(rr1.Body).Decode(&r1)
	_ = json.NewDecoder(rr2.Body).Decode(&r2)
	assert.Equal(t, r1["id"], r2["id"])
}

func TestHandler_Get_NotFound(t *testing.T) {
	rdb := newTestRedis(t)
	router, _ := newTestHandler(t, rdb)

	req := httptest.NewRequest(http.MethodGet, "/v1/payments/nonexistent-id", nil)
	rr := httptest.NewRecorder()
	router.ServeHTTP(rr, req)

	assert.Equal(t, http.StatusNotFound, rr.Code)
}

func TestHandler_Get_Found(t *testing.T) {
	rdb := newTestRedis(t)
	router, ps := newTestHandler(t, rdb)

	// Seed a payment directly in the store.
	p := &payment.Payment{
		ID:     payment.NewID(),
		Status: payment.StatusSettled,
		Source: payment.CurrencyAmount{Value: new(big.Rat).SetInt64(100), Currency: "USD"},
	}
	require.NoError(t, ps.Save(context.Background(), p))

	req := httptest.NewRequest(http.MethodGet, "/v1/payments/"+string(p.ID), nil)
	rr := httptest.NewRecorder()
	router.ServeHTTP(rr, req)

	assert.Equal(t, http.StatusOK, rr.Code)
	var resp map[string]interface{}
	require.NoError(t, json.NewDecoder(rr.Body).Decode(&resp))
	assert.Equal(t, string(p.ID), resp["id"])
	assert.Equal(t, "SETTLED", resp["status"])
}

func TestHandler_Healthz(t *testing.T) {
	rdb := newTestRedis(t)
	router, _ := newTestHandler(t, rdb)

	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	rr := httptest.NewRecorder()
	router.ServeHTTP(rr, req)

	assert.Equal(t, http.StatusOK, rr.Code)
}

