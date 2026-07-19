package service

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/zhenisduissekov/go-event-platform/internal/clock"
	"github.com/zhenisduissekov/go-event-platform/internal/domain"
)

// fakeStore is an in-memory EventStore for unit tests.
type fakeStore struct {
	byID  map[uuid.UUID]domain.Event
	byKey map[string]domain.Event // key = type + "\x00" + idempotencyKey
}

func newFakeStore() *fakeStore {
	return &fakeStore{byID: map[uuid.UUID]domain.Event{}, byKey: map[string]domain.Event{}}
}

func keyOf(typ, k string) string { return typ + "\x00" + k }

func (f *fakeStore) Insert(_ context.Context, e domain.Event) error {
	if e.IdempotencyKey != nil {
		kk := keyOf(e.Type, *e.IdempotencyKey)
		if _, ok := f.byKey[kk]; ok {
			return domain.ErrConflict
		}
		f.byKey[kk] = e
	}
	f.byID[e.ID] = e
	return nil
}

func (f *fakeStore) GetByID(_ context.Context, id uuid.UUID) (domain.Event, error) {
	e, ok := f.byID[id]
	if !ok {
		return domain.Event{}, domain.ErrNotFound
	}
	return e, nil
}

func (f *fakeStore) GetByIdempotencyKey(_ context.Context, typ, k string) (domain.Event, error) {
	e, ok := f.byKey[keyOf(typ, k)]
	if !ok {
		return domain.Event{}, domain.ErrNotFound
	}
	return e, nil
}

func (f *fakeStore) List(context.Context, domain.ListFilter) ([]domain.Event, error) {
	return nil, nil
}
func (f *fakeStore) Cancel(context.Context, uuid.UUID, time.Time) (domain.Event, error) {
	return domain.Event{}, nil
}
func (f *fakeStore) ListAttempts(context.Context, uuid.UUID) ([]domain.Attempt, error) {
	return nil, nil
}

func newSvc() (*EventService, *clock.Fixed) {
	clk := &clock.Fixed{T: time.Date(2026, 7, 19, 12, 0, 0, 0, time.UTC)}
	return New(newFakeStore(), clk, 3), clk
}

func TestCreate_ImmediateIsScheduledNow(t *testing.T) {
	svc, clk := newSvc()
	e, err := svc.Create(context.Background(), CreateInput{
		Type: "email.notification", Payload: json.RawMessage(`{"to":"a@b.c"}`),
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	// Immediate events start as scheduled with scheduled_at = now; the publisher
	// picks them up on its next scan.
	if e.Status != domain.StatusScheduled {
		t.Errorf("status = %s, want scheduled", e.Status)
	}
	if e.ScheduledAt == nil || !e.ScheduledAt.Equal(clk.Now()) {
		t.Errorf("immediate event should have scheduled_at = now")
	}
	if e.MaxRetries != 3 {
		t.Errorf("max_retries = %d, want default 3", e.MaxRetries)
	}
}

func TestCreate_FutureIsScheduled(t *testing.T) {
	svc, clk := newSvc()
	future := clk.Now().Add(time.Hour)
	e, err := svc.Create(context.Background(), CreateInput{
		Type: "email.notification", Payload: json.RawMessage(`{"to":"a@b.c"}`), ScheduledAt: &future,
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if e.Status != domain.StatusScheduled {
		t.Errorf("status = %s, want scheduled", e.Status)
	}
}

func TestCreate_Idempotent(t *testing.T) {
	svc, _ := newSvc()
	key := "req-123"
	in := CreateInput{Type: "email.notification", Payload: json.RawMessage(`{"to":"a@b.c"}`), IdempotencyKey: &key}
	first, err := svc.Create(context.Background(), in)
	if err != nil {
		t.Fatalf("first Create: %v", err)
	}
	second, err := svc.Create(context.Background(), in)
	if err != nil {
		t.Fatalf("second Create: %v", err)
	}
	if first.ID != second.ID {
		t.Errorf("idempotent create returned different IDs: %s vs %s", first.ID, second.ID)
	}
}

func TestCreate_Validation(t *testing.T) {
	svc, _ := newSvc()
	cases := []CreateInput{
		{Type: "unknown.type", Payload: json.RawMessage(`{}`)},
		{Type: "email.notification"},                                       // no payload
		{Type: "email.notification", Payload: json.RawMessage(`not json`)}, // invalid json
	}
	for i, in := range cases {
		if _, err := svc.Create(context.Background(), in); err == nil {
			t.Errorf("case %d: expected validation error, got nil", i)
		} else {
			var ve ValidationError
			if !errors.As(err, &ve) {
				t.Errorf("case %d: expected ValidationError, got %T", i, err)
			}
		}
	}
}
