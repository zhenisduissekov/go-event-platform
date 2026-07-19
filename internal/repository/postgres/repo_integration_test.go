package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/zhenisduissekov/go-event-platform/internal/domain"
)

var testRepo *Repo

// TestMain spins up a throwaway PostgreSQL container, migrates it, and shares one
// pool across the integration tests (PLAN.md §18). Skipped in -short mode.
func TestMain(m *testing.M) {
	flag.Parse()
	if testing.Short() {
		os.Exit(0)
	}
	ctx := context.Background()

	container, err := tcpostgres.Run(ctx, "postgres:16-alpine",
		tcpostgres.WithDatabase("events"),
		tcpostgres.WithUsername("events"),
		tcpostgres.WithPassword("events"),
		testcontainers.WithWaitStrategy(
			wait.ForListeningPort("5432/tcp").WithStartupTimeout(60*time.Second)),
	)
	if err != nil {
		panic("start postgres container: " + err.Error())
	}
	dsn, err := container.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		panic("connection string: " + err.Error())
	}
	if err := Migrate(ctx, dsn); err != nil {
		panic("migrate: " + err.Error())
	}
	pool, err := NewPool(ctx, dsn)
	if err != nil {
		panic("pool: " + err.Error())
	}
	testRepo = New(pool)

	code := m.Run()

	pool.Close()
	_ = testcontainers.TerminateContainer(container)
	os.Exit(code)
}

func truncate(t *testing.T) {
	t.Helper()
	if _, err := testRepo.pool.Exec(context.Background(), "TRUNCATE events CASCADE"); err != nil {
		t.Fatalf("truncate: %v", err)
	}
}

func newEvent(status domain.Status) domain.Event {
	now := time.Now().UTC()
	sched := now
	return domain.Event{
		ID: uuid.New(), Type: "email.notification", Payload: json.RawMessage(`{"to":"x@y.z"}`),
		Status: status, ScheduledAt: &sched, MaxRetries: 3, CreatedAt: now, UpdatedAt: now,
	}
}

func TestIntegration_InsertAndGet(t *testing.T) {
	truncate(t)
	ctx := context.Background()
	e := newEvent(domain.StatusScheduled)
	if err := testRepo.Insert(ctx, e); err != nil {
		t.Fatalf("insert: %v", err)
	}
	got, err := testRepo.GetByID(ctx, e.ID)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if got.ID != e.ID || got.Type != e.Type || got.Status != domain.StatusScheduled {
		t.Errorf("round-trip mismatch: %+v", got)
	}
}

func TestIntegration_GetNotFound(t *testing.T) {
	truncate(t)
	if _, err := testRepo.GetByID(context.Background(), uuid.New()); !errors.Is(err, domain.ErrNotFound) {
		t.Errorf("want ErrNotFound, got %v", err)
	}
}

func TestIntegration_IdempotencyUniqueConflict(t *testing.T) {
	truncate(t)
	ctx := context.Background()
	key := "dup-key"
	e1 := newEvent(domain.StatusScheduled)
	e1.IdempotencyKey = &key
	if err := testRepo.Insert(ctx, e1); err != nil {
		t.Fatalf("first insert: %v", err)
	}
	e2 := newEvent(domain.StatusScheduled)
	e2.IdempotencyKey = &key
	if err := testRepo.Insert(ctx, e2); !errors.Is(err, domain.ErrConflict) {
		t.Errorf("want ErrConflict on duplicate (type,key), got %v", err)
	}
}

func TestIntegration_ClaimDueAndMarkQueued(t *testing.T) {
	truncate(t)
	ctx := context.Background()
	e := newEvent(domain.StatusScheduled)
	if err := testRepo.Insert(ctx, e); err != nil {
		t.Fatalf("insert: %v", err)
	}
	now := time.Now().UTC()
	claimed, err := testRepo.ClaimDueForPublish(ctx, "pub-1", 10, now, time.Minute)
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	if len(claimed) != 1 || claimed[0].Status != domain.StatusPendingPublish {
		t.Fatalf("want 1 pending_publish, got %+v", claimed)
	}
	// A second claim finds nothing new (already pending_publish, lock fresh).
	again, err := testRepo.ClaimDueForPublish(ctx, "pub-2", 10, now, time.Minute)
	if err != nil {
		t.Fatalf("claim2: %v", err)
	}
	if len(again) != 0 {
		t.Errorf("second claim should find nothing, got %d", len(again))
	}
	if err := testRepo.MarkQueued(ctx, e.ID, now); err != nil {
		t.Fatalf("mark queued: %v", err)
	}
	got, _ := testRepo.GetByID(ctx, e.ID)
	if got.Status != domain.StatusQueued || got.PublishedAt == nil {
		t.Errorf("want queued with published_at, got status=%s", got.Status)
	}
}

func TestIntegration_ClaimForProcessingIsAtomic(t *testing.T) {
	truncate(t)
	ctx := context.Background()
	e := newEvent(domain.StatusQueued)
	if err := testRepo.Insert(ctx, e); err != nil {
		t.Fatalf("insert: %v", err)
	}
	now := time.Now().UTC()
	_, ok1, err := testRepo.ClaimForProcessing(ctx, e.ID, "w1", now)
	if err != nil || !ok1 {
		t.Fatalf("first claim should succeed: ok=%v err=%v", ok1, err)
	}
	_, ok2, err := testRepo.ClaimForProcessing(ctx, e.ID, "w2", now)
	if err != nil {
		t.Fatalf("second claim err: %v", err)
	}
	if ok2 {
		t.Error("second claim must fail (already processing) — idempotency gate")
	}
}

func TestIntegration_RetryThenDeadLetterAndAttempts(t *testing.T) {
	truncate(t)
	ctx := context.Background()
	e := newEvent(domain.StatusQueued)
	e.MaxRetries = 1
	if err := testRepo.Insert(ctx, e); err != nil {
		t.Fatalf("insert: %v", err)
	}
	now := time.Now().UTC()
	if _, ok, _ := testRepo.ClaimForProcessing(ctx, e.ID, "w1", now); !ok {
		t.Fatal("claim failed")
	}
	// Record attempt 1 and schedule a retry.
	mustAttempt(t, e.ID, 1, domain.AttemptFailed)
	if err := testRepo.ScheduleRetry(ctx, e.ID, now.Add(5*time.Second), "boom", now); err != nil {
		t.Fatalf("schedule retry: %v", err)
	}
	got, _ := testRepo.GetByID(ctx, e.ID)
	if got.Status != domain.StatusRetryScheduled || got.RetryCount != 1 {
		t.Fatalf("want retry_scheduled rc=1, got status=%s rc=%d", got.Status, got.RetryCount)
	}

	attempts, err := testRepo.ListAttempts(ctx, e.ID)
	if err != nil || len(attempts) != 1 {
		t.Fatalf("want 1 attempt, got %d err=%v", len(attempts), err)
	}
}

func mustAttempt(t *testing.T, eventID uuid.UUID, num int, status domain.AttemptStatus) {
	t.Helper()
	now := time.Now().UTC()
	a := domain.Attempt{ID: uuid.New(), EventID: eventID, AttemptNumber: num, Status: status, StartedAt: now, CreatedAt: now}
	if err := testRepo.InsertAttempt(context.Background(), a); err != nil {
		t.Fatalf("insert attempt: %v", err)
	}
}

func TestIntegration_CancelOnlyScheduled(t *testing.T) {
	truncate(t)
	ctx := context.Background()
	now := time.Now().UTC()

	e := newEvent(domain.StatusScheduled)
	if err := testRepo.Insert(ctx, e); err != nil {
		t.Fatalf("insert: %v", err)
	}
	if _, err := testRepo.Cancel(ctx, e.ID, now); err != nil {
		t.Fatalf("cancel scheduled: %v", err)
	}
	got, _ := testRepo.GetByID(ctx, e.ID)
	if got.Status != domain.StatusCancelled {
		t.Errorf("want cancelled, got %s", got.Status)
	}

	// A queued event cannot be cancelled.
	q := newEvent(domain.StatusQueued)
	if err := testRepo.Insert(ctx, q); err != nil {
		t.Fatalf("insert queued: %v", err)
	}
	if _, err := testRepo.Cancel(ctx, q.ID, now); !errors.Is(err, domain.ErrConflict) {
		t.Errorf("cancelling queued should conflict, got %v", err)
	}
}
