package postgres

import (
	"context"
	"fmt"

	"github.com/google/uuid"

	"github.com/zhenisduissekov/go-event-platform/internal/domain"
)

// InsertAttempt records a processing attempt. The (event_id, attempt_number)
// unique constraint makes duplicate inserts a conflict.
func (r *Repo) InsertAttempt(ctx context.Context, a domain.Attempt) error {
	const q = `INSERT INTO event_attempts
		(id, event_id, attempt_number, status, error_type, error_message, started_at, finished_at, worker_id, created_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)`
	_, err := r.pool.Exec(ctx, q,
		a.ID, a.EventID, a.AttemptNumber, a.Status, a.ErrorType, a.ErrorMessage,
		a.StartedAt, a.FinishedAt, a.WorkerID, a.CreatedAt,
	)
	if err != nil {
		if isUniqueViolation(err) {
			return domain.ErrConflict
		}
		return fmt.Errorf("insert attempt: %w", err)
	}
	return nil
}

// ListAttempts returns all attempts for an event, oldest first.
func (r *Repo) ListAttempts(ctx context.Context, eventID uuid.UUID) ([]domain.Attempt, error) {
	const q = `SELECT id, event_id, attempt_number, status, error_type, error_message,
		started_at, finished_at, worker_id, created_at
		FROM event_attempts WHERE event_id = $1 ORDER BY attempt_number ASC`
	rows, err := r.pool.Query(ctx, q, eventID)
	if err != nil {
		return nil, fmt.Errorf("list attempts: %w", err)
	}
	defer rows.Close()

	var out []domain.Attempt
	for rows.Next() {
		var a domain.Attempt
		if err := rows.Scan(&a.ID, &a.EventID, &a.AttemptNumber, &a.Status, &a.ErrorType,
			&a.ErrorMessage, &a.StartedAt, &a.FinishedAt, &a.WorkerID, &a.CreatedAt); err != nil {
			return nil, fmt.Errorf("scan attempt: %w", err)
		}
		out = append(out, a)
	}
	return out, rows.Err()
}
