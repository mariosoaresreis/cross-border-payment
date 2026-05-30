package api

import (
	"encoding/json"
	"errors"
	"math/big"
	"net/http"

	"github.com/go-chi/chi/v5"
	"github.com/rs/zerolog"
	"github.com/thunes/payment-routing/internal/payment"
	"github.com/thunes/payment-routing/internal/platform/idempotency"
	"github.com/thunes/payment-routing/internal/saga"
)

type Handler struct {
	orchestrator *saga.Orchestrator
	idem         *idempotency.Store
	payments     saga.PaymentStore
	logger       zerolog.Logger
}

func NewHandler(orch *saga.Orchestrator, idem *idempotency.Store, payments saga.PaymentStore, logger zerolog.Logger) *Handler {
	return &Handler{orchestrator: orch, idem: idem, payments: payments, logger: logger}
}

func (h *Handler) Routes() http.Handler {
	r := chi.NewRouter()
	r.Post("/v1/payments", h.Submit)
	r.Get("/v1/payments/{id}", h.Get)
	r.Get("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	return r
}

type submitRequest struct {
	SenderCountry   string `json:"sender_country"`
	ReceiverCountry string `json:"receiver_country"`
	SourceAmount    string `json:"source_amount"`
	SourceCurrency  string `json:"source_currency"`
	TargetCurrency  string `json:"target_currency"`
}

type paymentResponse struct {
	ID              string `json:"id"`
	Status          string `json:"status"`
	SourceAmount    string `json:"source_amount"`
	SourceCurrency  string `json:"source_currency"`
	DestAmount      string `json:"dest_amount,omitempty"`
	DestCurrency    string `json:"dest_currency,omitempty"`
	CorridorID      string `json:"corridor_id,omitempty"`
	RetryCount      int    `json:"retry_count"`
	FailureReason   string `json:"failure_reason,omitempty"`
}

// Submit accepts a payment, enforces idempotency, and runs the saga.
//
//	POST /v1/payments
//	Idempotency-Key: <client-generated UUID>
//	{"sender_country":"US","receiver_country":"KE","source_amount":"100","source_currency":"USD","target_currency":"KES"}
func (h *Handler) Submit(w http.ResponseWriter, r *http.Request) {
	idemKey := r.Header.Get("Idempotency-Key")
	if idemKey == "" {
		writeError(w, http.StatusBadRequest, "Idempotency-Key header required")
		return
	}

	// Idempotency check — returns cached result on replay.
	cached, err := h.idem.Reserve(r.Context(), idemKey)
	if err != nil {
		if errors.Is(err, idempotency.ErrInFlight) {
			writeError(w, http.StatusConflict, "request in flight; retry after 1s")
			return
		}
		writeError(w, http.StatusInternalServerError, "idempotency store error")
		return
	}
	if cached != nil {
		// Idempotent replay — return the original response.
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Idempotent-Replay", "true")
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write(cached)
		return
	}
	defer func() {
		if err != nil {
			_ = h.idem.Release(r.Context(), idemKey)
		}
	}()

	var req submitRequest
	if err = json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}

	amount := new(big.Rat)
	if _, ok := amount.SetString(req.SourceAmount); !ok {
		writeError(w, http.StatusBadRequest, "source_amount must be a valid decimal")
		return
	}

	p, err := h.orchestrator.Submit(r.Context(), saga.SubmitRequest{
		IdempotencyKey:  idemKey,
		SenderCountry:   req.SenderCountry,
		ReceiverCountry: req.ReceiverCountry,
		SourceAmount:    amount,
		SourceCurrency:  req.SourceCurrency,
		TargetCurrency:  req.TargetCurrency,
	})
	if err != nil && p == nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	resp := toResponse(p)
	_ = h.idem.Complete(r.Context(), idemKey, resp)
	writeJSON(w, http.StatusCreated, resp)
}

// Get returns the current state of a payment.
//
//	GET /v1/payments/{id}
func (h *Handler) Get(w http.ResponseWriter, r *http.Request) {
	id := payment.ID(chi.URLParam(r, "id"))
	p, err := h.payments.Get(r.Context(), id)
	if err != nil {
		if errors.Is(err, payment.ErrNotFound) {
			writeError(w, http.StatusNotFound, "payment not found")
			return
		}
		writeError(w, http.StatusInternalServerError, "internal error")
		return
	}
	writeJSON(w, http.StatusOK, toResponse(p))
}

func toResponse(p *payment.Payment) paymentResponse {
	resp := paymentResponse{
		ID:             string(p.ID),
		Status:         string(p.Status),
		SourceAmount:   p.Source.Value.FloatString(2),
		SourceCurrency: p.Source.Currency,
		CorridorID:     p.CorridorID,
		RetryCount:     p.RetryCount,
		FailureReason:  p.FailureReason,
	}
	if p.Destination.Value != nil {
		resp.DestAmount = p.Destination.Value.FloatString(2)
		resp.DestCurrency = p.Destination.Currency
	}
	return resp
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
