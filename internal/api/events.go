package api

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/google/uuid"

	"github.com/zhenisduissekov/go-event-platform/internal/domain"
	"github.com/zhenisduissekov/go-event-platform/internal/service"
)

type createEventRequest struct {
	Type        string          `json:"type"`
	Payload     json.RawMessage `json:"payload"`
	ScheduledAt *time.Time      `json:"scheduled_at,omitempty"`
	MaxRetries  *int            `json:"max_retries,omitempty"`
}

func (h *Handler) createEvent(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	var req createEventRequest
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		if errors.Is(err, io.EOF) {
			h.writeError(w, r, service.ValidationError{Msg: "request body is required"})
			return
		}
		h.writeError(w, r, service.ValidationError{Msg: "invalid JSON: " + err.Error()})
		return
	}

	in := service.CreateInput{
		Type:        req.Type,
		Payload:     req.Payload,
		ScheduledAt: req.ScheduledAt,
		MaxRetries:  req.MaxRetries,
	}
	if key := r.Header.Get("Idempotency-Key"); key != "" {
		in.IdempotencyKey = &key
	}

	e, err := h.svc.Create(r.Context(), in)
	if err != nil {
		h.metrics.EventsFailed.Inc()
		h.writeError(w, r, err)
		return
	}
	h.metrics.EventsCreated.Inc()
	writeJSON(w, http.StatusCreated, e)
}

func (h *Handler) getEvent(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		h.writeError(w, r, service.ValidationError{Msg: "invalid event id"})
		return
	}
	e, err := h.svc.Get(r.Context(), id)
	if err != nil {
		h.writeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, e)
}

func (h *Handler) listEvents(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	f := domain.ListFilter{
		Status: q.Get("status"),
		Type:   q.Get("type"),
	}
	if v := q.Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			h.writeError(w, r, service.ValidationError{Msg: "limit must be an integer"})
			return
		}
		f.Limit = n
	}
	if v := q.Get("offset"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			h.writeError(w, r, service.ValidationError{Msg: "offset must be a non-negative integer"})
			return
		}
		f.Offset = n
	}

	events, err := h.svc.List(r.Context(), f)
	if err != nil {
		h.writeError(w, r, err)
		return
	}
	if events == nil {
		events = []domain.Event{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"events": events, "count": len(events)})
}

func (h *Handler) cancelEvent(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		h.writeError(w, r, service.ValidationError{Msg: "invalid event id"})
		return
	}
	e, err := h.svc.Cancel(r.Context(), id)
	if err != nil {
		h.writeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, e)
}

func (h *Handler) getAttempts(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		h.writeError(w, r, service.ValidationError{Msg: "invalid event id"})
		return
	}
	attempts, err := h.svc.Attempts(r.Context(), id)
	if err != nil {
		h.writeError(w, r, err)
		return
	}
	if attempts == nil {
		attempts = []domain.Attempt{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"attempts": attempts, "count": len(attempts)})
}
