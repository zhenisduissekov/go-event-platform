package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/zhenisduissekov/go-event-platform/internal/domain"
)

// ClaimDueForPublish atomically claims up to `limit` events that are due for
// publication and marks them pending_publish. It selects:
//   - scheduled events whose scheduled_at <= now,
//   - retry_scheduled events whose next_attempt_at <= now,
//   - pending_publish events whose lock is stale (crash recovery).
//
// It uses FOR UPDATE SKIP LOCKED so multiple publishers never claim the same row
// (PLAN.md §12).
func (r *Repo) ClaimDueForPublish(ctx context.Context, workerID string, limit int, now time.Time, staleLockTimeout time.Duration) ([]domain.Event, error) {
	staleBefore := now.Add(-staleLockTimeout)
	const q = `
	WITH due AS (
		SELECT id FROM events
		WHERE
			(status = 'scheduled'       AND scheduled_at   <= $1) OR
			(status = 'retry_scheduled' AND next_attempt_at <= $1) OR
			(status = 'pending_publish' AND locked_at IS NOT NULL AND locked_at < $2)
		ORDER BY created_at
		FOR UPDATE SKIP LOCKED
		LIMIT $3
	)
	UPDATE events e
	SET status = 'pending_publish', locked_at = $1, locked_by = $4, updated_at = $1
	FROM due
	WHERE e.id = due.id
	RETURNING ` + eventColumnsE
	rows, err := r.pool.Query(ctx, q, now, staleBefore, limit, workerID)
	if err != nil {
		return nil, fmt.Errorf("claim due for publish: %w", err)
	}
	defer rows.Close()

	var out []domain.Event
	for rows.Next() {
		e, err := scanEvent(rows)
		if err != nil {
			return nil, fmt.Errorf("scan claimed event: %w", err)
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// MarkQueued moves a pending_publish event to queued after a successful publish.
func (r *Repo) MarkQueued(ctx context.Context, id uuid.UUID, now time.Time) error {
	const q = `UPDATE events
		SET status = 'queued', published_at = $2, locked_at = NULL, locked_by = NULL, updated_at = $2
		WHERE id = $1 AND status = 'pending_publish'`
	tag, err := r.pool.Exec(ctx, q, id, now)
	if err != nil {
		return fmt.Errorf("mark queued: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return domain.ErrConflict
	}
	return nil
}

// ClaimForProcessing atomically moves a queued event to processing and returns
// it. The bool is false (with no error) when the event was not in a claimable
// state — e.g. already processed, cancelled, or claimed by another worker. This
// is the worker's idempotency gate (PLAN.md §10).
func (r *Repo) ClaimForProcessing(ctx context.Context, id uuid.UUID, workerID string, now time.Time) (domain.Event, bool, error) {
	const q = `UPDATE events
		SET status = 'processing', processing_started_at = $2, locked_at = $2, locked_by = $3, updated_at = $2
		WHERE id = $1 AND status = 'queued'
		RETURNING ` + eventColumns
	e, err := scanEvent(r.pool.QueryRow(ctx, q, id, now, workerID))
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.Event{}, false, nil
	}
	if err != nil {
		return domain.Event{}, false, fmt.Errorf("claim for processing: %w", err)
	}
	return e, true, nil
}

// MarkProcessed moves a processing event to the terminal processed state.
func (r *Repo) MarkProcessed(ctx context.Context, id uuid.UUID, now time.Time) error {
	const q = `UPDATE events
		SET status = 'processed', processed_at = $2, last_error = NULL,
			locked_at = NULL, locked_by = NULL, updated_at = $2
		WHERE id = $1 AND status = 'processing'`
	tag, err := r.pool.Exec(ctx, q, id, now)
	if err != nil {
		return fmt.Errorf("mark processed: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return domain.ErrConflict
	}
	return nil
}

// ScheduleRetry moves a processing event to retry_scheduled, increments
// retry_count, and sets next_attempt_at. The publisher will republish it when due.
func (r *Repo) ScheduleRetry(ctx context.Context, id uuid.UUID, nextAttemptAt time.Time, lastErr string, now time.Time) error {
	const q = `UPDATE events
		SET status = 'retry_scheduled', retry_count = retry_count + 1,
			next_attempt_at = $2, last_error = $3,
			locked_at = NULL, locked_by = NULL, updated_at = $4
		WHERE id = $1 AND status = 'processing'`
	tag, err := r.pool.Exec(ctx, q, id, nextAttemptAt, lastErr, now)
	if err != nil {
		return fmt.Errorf("schedule retry: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return domain.ErrConflict
	}
	return nil
}

// MarkDeadLetter moves a processing event to the terminal dead_letter state.
func (r *Repo) MarkDeadLetter(ctx context.Context, id uuid.UUID, lastErr string, now time.Time) error {
	const q = `UPDATE events
		SET status = 'dead_letter', last_error = $2,
			locked_at = NULL, locked_by = NULL, updated_at = $3
		WHERE id = $1 AND status = 'processing'`
	tag, err := r.pool.Exec(ctx, q, id, lastErr, now)
	if err != nil {
		return fmt.Errorf("mark dead letter: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return domain.ErrConflict
	}
	return nil
}
