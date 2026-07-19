package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/zhenisduissekov/go-event-platform/internal/domain"
)

// Repo is the PostgreSQL-backed event repository.
type Repo struct {
	pool *pgxpool.Pool
}

// New returns a Repo over the given pool.
func New(pool *pgxpool.Pool) *Repo { return &Repo{pool: pool} }

// Ping checks database connectivity (used by readiness probes).
func (r *Repo) Ping(ctx context.Context) error { return r.pool.Ping(ctx) }

const eventColumns = `id, type, payload, status, idempotency_key, scheduled_at,
	next_attempt_at, retry_count, max_retries, last_error, locked_at, locked_by,
	published_at, processing_started_at, processed_at, cancelled_at, created_at, updated_at`

// eventColumnsE is the same list qualified with the "e" table alias, for queries
// that join another relation (e.g. the publisher's UPDATE ... FROM due).
const eventColumnsE = `e.id, e.type, e.payload, e.status, e.idempotency_key, e.scheduled_at,
	e.next_attempt_at, e.retry_count, e.max_retries, e.last_error, e.locked_at, e.locked_by,
	e.published_at, e.processing_started_at, e.processed_at, e.cancelled_at, e.created_at, e.updated_at`

type scannable interface {
	Scan(dest ...any) error
}

func scanEvent(row scannable) (domain.Event, error) {
	var e domain.Event
	var payload []byte
	err := row.Scan(
		&e.ID, &e.Type, &payload, &e.Status, &e.IdempotencyKey, &e.ScheduledAt,
		&e.NextAttemptAt, &e.RetryCount, &e.MaxRetries, &e.LastError, &e.LockedAt, &e.LockedBy,
		&e.PublishedAt, &e.ProcessingStartedAt, &e.ProcessedAt, &e.CancelledAt, &e.CreatedAt, &e.UpdatedAt,
	)
	if err != nil {
		return domain.Event{}, err
	}
	e.Payload = payload
	return e, nil
}

func isUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23505"
}

// Insert stores a new event. It returns domain.ErrConflict if an event with the
// same (type, idempotency_key) already exists.
func (r *Repo) Insert(ctx context.Context, e domain.Event) error {
	const q = `INSERT INTO events (` + eventColumns + `)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18)`
	_, err := r.pool.Exec(ctx, q,
		e.ID, e.Type, []byte(e.Payload), e.Status, e.IdempotencyKey, e.ScheduledAt,
		e.NextAttemptAt, e.RetryCount, e.MaxRetries, e.LastError, e.LockedAt, e.LockedBy,
		e.PublishedAt, e.ProcessingStartedAt, e.ProcessedAt, e.CancelledAt, e.CreatedAt, e.UpdatedAt,
	)
	if err != nil {
		if isUniqueViolation(err) {
			return domain.ErrConflict
		}
		return fmt.Errorf("insert event: %w", err)
	}
	return nil
}

// GetByID returns an event or domain.ErrNotFound.
func (r *Repo) GetByID(ctx context.Context, id uuid.UUID) (domain.Event, error) {
	const q = `SELECT ` + eventColumns + ` FROM events WHERE id = $1`
	e, err := scanEvent(r.pool.QueryRow(ctx, q, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.Event{}, domain.ErrNotFound
	}
	if err != nil {
		return domain.Event{}, fmt.Errorf("get event: %w", err)
	}
	return e, nil
}

// GetByIdempotencyKey returns the existing event for (type, key) or ErrNotFound.
func (r *Repo) GetByIdempotencyKey(ctx context.Context, typ, key string) (domain.Event, error) {
	const q = `SELECT ` + eventColumns + ` FROM events WHERE type = $1 AND idempotency_key = $2`
	e, err := scanEvent(r.pool.QueryRow(ctx, q, typ, key))
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.Event{}, domain.ErrNotFound
	}
	if err != nil {
		return domain.Event{}, fmt.Errorf("get by idempotency key: %w", err)
	}
	return e, nil
}

// List returns events matching the filter, newest first.
func (r *Repo) List(ctx context.Context, f domain.ListFilter) ([]domain.Event, error) {
	q := `SELECT ` + eventColumns + ` FROM events WHERE 1=1`
	args := []any{}
	i := 1
	if f.Status != "" {
		q += fmt.Sprintf(" AND status = $%d", i)
		args = append(args, f.Status)
		i++
	}
	if f.Type != "" {
		q += fmt.Sprintf(" AND type = $%d", i)
		args = append(args, f.Type)
		i++
	}
	limit := f.Limit
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	q += fmt.Sprintf(" ORDER BY created_at DESC LIMIT $%d OFFSET $%d", i, i+1)
	args = append(args, limit, f.Offset)

	rows, err := r.pool.Query(ctx, q, args...)
	if err != nil {
		return nil, fmt.Errorf("list events: %w", err)
	}
	defer rows.Close()

	var out []domain.Event
	for rows.Next() {
		e, err := scanEvent(rows)
		if err != nil {
			return nil, fmt.Errorf("scan event: %w", err)
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// Cancel transitions a scheduled/retry_scheduled event to cancelled. It returns
// domain.ErrNotFound if the event is missing, or domain.ErrConflict if the event
// is in a non-cancellable state.
func (r *Repo) Cancel(ctx context.Context, id uuid.UUID, now time.Time) (domain.Event, error) {
	const q = `UPDATE events
		SET status = 'cancelled', cancelled_at = $2, locked_at = NULL, locked_by = NULL, updated_at = $2
		WHERE id = $1 AND status IN ('scheduled','retry_scheduled')
		RETURNING ` + eventColumns
	e, err := scanEvent(r.pool.QueryRow(ctx, q, id, now))
	if errors.Is(err, pgx.ErrNoRows) {
		// Distinguish "missing" from "not cancellable".
		if _, gerr := r.GetByID(ctx, id); errors.Is(gerr, domain.ErrNotFound) {
			return domain.Event{}, domain.ErrNotFound
		}
		return domain.Event{}, domain.ErrConflict
	}
	if err != nil {
		return domain.Event{}, fmt.Errorf("cancel event: %w", err)
	}
	return e, nil
}
