// Package service holds application logic that sits between the HTTP API and the
// repository: event creation with idempotency, retrieval, listing, cancellation.
package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/zhenisduissekov/go-event-platform/internal/clock"
	"github.com/zhenisduissekov/go-event-platform/internal/domain"
)

// EventStore is the subset of the repository the service depends on. Keeping it
// small lets the service be unit-tested with a fake (PLAN.md §18).
type EventStore interface {
	Insert(ctx context.Context, e domain.Event) error
	GetByID(ctx context.Context, id uuid.UUID) (domain.Event, error)
	GetByIdempotencyKey(ctx context.Context, typ, key string) (domain.Event, error)
	List(ctx context.Context, f domain.ListFilter) ([]domain.Event, error)
	Cancel(ctx context.Context, id uuid.UUID, now time.Time) (domain.Event, error)
	ListAttempts(ctx context.Context, id uuid.UUID) ([]domain.Attempt, error)
}

// EventService implements the create/read/cancel use cases.
type EventService struct {
	store           EventStore
	clk             clock.Clock
	defaultMaxRetry int
}

// New builds an EventService.
func New(store EventStore, clk clock.Clock, defaultMaxRetry int) *EventService {
	return &EventService{store: store, clk: clk, defaultMaxRetry: defaultMaxRetry}
}

// CreateInput describes a new event request.
type CreateInput struct {
	Type           string
	Payload        json.RawMessage
	ScheduledAt    *time.Time
	MaxRetries     *int
	IdempotencyKey *string
}

// ValidationError signals invalid input (mapped to HTTP 400).
type ValidationError struct{ Msg string }

func (e ValidationError) Error() string { return e.Msg }

func (in CreateInput) validate() error {
	if !domain.IsKnownType(in.Type) {
		return ValidationError{Msg: fmt.Sprintf("unknown event type %q", in.Type)}
	}
	if len(in.Payload) == 0 {
		return ValidationError{Msg: "payload is required"}
	}
	if !json.Valid(in.Payload) {
		return ValidationError{Msg: "payload must be valid JSON"}
	}
	if in.MaxRetries != nil && *in.MaxRetries < 0 {
		return ValidationError{Msg: "max_retries must be >= 0"}
	}
	return nil
}

// Create persists a new event. If an idempotency key is supplied and an event
// with the same (type, key) already exists, the existing event is returned
// unchanged (PLAN.md §10).
func (s *EventService) Create(ctx context.Context, in CreateInput) (domain.Event, error) {
	if err := in.validate(); err != nil {
		return domain.Event{}, err
	}

	// Fast path: return existing event for a known idempotency key.
	if in.IdempotencyKey != nil {
		if existing, err := s.store.GetByIdempotencyKey(ctx, in.Type, *in.IdempotencyKey); err == nil {
			return existing, nil
		} else if !errors.Is(err, domain.ErrNotFound) {
			return domain.Event{}, err
		}
	}

	now := s.clk.Now()
	maxRetries := s.defaultMaxRetry
	if in.MaxRetries != nil {
		maxRetries = *in.MaxRetries
	}

	e := domain.Event{
		ID:             uuid.New(),
		Type:           in.Type,
		Payload:        in.Payload,
		IdempotencyKey: in.IdempotencyKey,
		RetryCount:     0,
		MaxRetries:     maxRetries,
		CreatedAt:      now,
		UpdatedAt:      now,
	}

	// Both immediate and future events start as `scheduled`; the difference is
	// only scheduled_at. The publisher claims due scheduled events (scheduled_at
	// <= now) and moves them scheduled -> pending_publish -> queued. Keeping
	// `pending_publish` exclusively for "claimed by the publisher" makes the
	// state machine consistent and the claim query simple.
	e.Status = domain.StatusScheduled
	if in.ScheduledAt != nil && in.ScheduledAt.After(now) {
		e.ScheduledAt = in.ScheduledAt
	} else {
		e.ScheduledAt = &now
	}

	err := s.store.Insert(ctx, e)
	if errors.Is(err, domain.ErrConflict) && in.IdempotencyKey != nil {
		// Lost an idempotency race — reload and return the winner.
		return s.store.GetByIdempotencyKey(ctx, in.Type, *in.IdempotencyKey)
	}
	if err != nil {
		return domain.Event{}, err
	}
	return e, nil
}

// Get returns an event by ID.
func (s *EventService) Get(ctx context.Context, id uuid.UUID) (domain.Event, error) {
	return s.store.GetByID(ctx, id)
}

// List returns events matching the filter.
func (s *EventService) List(ctx context.Context, f domain.ListFilter) ([]domain.Event, error) {
	return s.store.List(ctx, f)
}

// Cancel cancels a scheduled/retry_scheduled event.
func (s *EventService) Cancel(ctx context.Context, id uuid.UUID) (domain.Event, error) {
	return s.store.Cancel(ctx, id, s.clk.Now())
}

// Attempts returns the processing history for an event.
func (s *EventService) Attempts(ctx context.Context, id uuid.UUID) ([]domain.Attempt, error) {
	// Surface not-found for the parent event so the API can 404 correctly.
	if _, err := s.store.GetByID(ctx, id); err != nil {
		return nil, err
	}
	return s.store.ListAttempts(ctx, id)
}
