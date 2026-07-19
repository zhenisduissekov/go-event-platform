// Package api exposes the HTTP interface of the event platform (PLAN.md §6.1, §14).
package api

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/google/uuid"

	"github.com/zhenisduissekov/go-event-platform/internal/domain"
	"github.com/zhenisduissekov/go-event-platform/internal/observability"
	"github.com/zhenisduissekov/go-event-platform/internal/service"
)

const maxBodyBytes = 1 << 20 // 1 MiB request body limit (PLAN.md §19)

type ctxKey string

const requestIDKey ctxKey = "request_id"

// Handler wires the event service to HTTP routes.
type Handler struct {
	svc     *service.EventService
	log     *slog.Logger
	metrics *observability.APIMetrics
}

// NewHandler builds an API handler.
func NewHandler(svc *service.EventService, log *slog.Logger, m *observability.APIMetrics) *Handler {
	return &Handler{svc: svc, log: log, metrics: m}
}

// RegisterRoutes adds the event API routes (with per-route middleware) to mux,
// so the process can serve them alongside health/metrics.
func (h *Handler) RegisterRoutes(mux *http.ServeMux) {
	mux.Handle("POST /events", h.instrument("POST /events", h.createEvent))
	mux.Handle("GET /events/{id}", h.instrument("GET /events/{id}", h.getEvent))
	mux.Handle("GET /events", h.instrument("GET /events", h.listEvents))
	mux.Handle("POST /events/{id}/cancel", h.instrument("POST /events/{id}/cancel", h.cancelEvent))
	mux.Handle("GET /events/{id}/attempts", h.instrument("GET /events/{id}/attempts", h.getAttempts))
}

// statusRecorder captures the response status for metrics/logging.
type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

// instrument adds request-id, structured access logging, and metrics.
func (h *Handler) instrument(route string, next http.HandlerFunc) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()

		reqID := r.Header.Get("X-Request-Id")
		if reqID == "" {
			reqID = uuid.NewString()
		}
		w.Header().Set("X-Request-Id", reqID)
		ctx := context.WithValue(r.Context(), requestIDKey, reqID)

		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next(rec, r.WithContext(ctx))

		dur := time.Since(start)
		h.metrics.RequestsTotal.WithLabelValues(r.Method, route, http.StatusText(rec.status)).Inc()
		h.metrics.RequestDuration.WithLabelValues(r.Method, route).Observe(dur.Seconds())
		h.log.Info("http request",
			"request_id", reqID, "method", r.Method, "route", route,
			"status", rec.status, "duration_ms", dur.Milliseconds(),
		)
	})
}

// --- response helpers ---

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

type errorBody struct {
	Error struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
	RequestID string `json:"request_id,omitempty"`
}

// writeError maps errors to consistent HTTP responses (PLAN.md §19).
func (h *Handler) writeError(w http.ResponseWriter, r *http.Request, err error) {
	status, code := http.StatusInternalServerError, "internal_error"

	var ve service.ValidationError
	switch {
	case errors.As(err, &ve):
		status, code = http.StatusBadRequest, "validation_error"
	case errors.Is(err, domain.ErrNotFound):
		status, code = http.StatusNotFound, "not_found"
	case errors.Is(err, domain.ErrConflict):
		status, code = http.StatusConflict, "conflict"
	}

	if status == http.StatusInternalServerError {
		h.log.Error("request failed", "error", err.Error())
	}

	var body errorBody
	body.Error.Code = code
	body.Error.Message = err.Error()
	if id, ok := r.Context().Value(requestIDKey).(string); ok {
		body.RequestID = id
	}
	writeJSON(w, status, body)
}
