package domain

import (
	"time"

	"github.com/google/uuid"
)

// AttemptStatus records the outcome of a single processing attempt.
type AttemptStatus string

const (
	AttemptSucceeded AttemptStatus = "succeeded"
	AttemptFailed    AttemptStatus = "failed"
)

// Attempt is one processing attempt for an event (PLAN.md §8.2). Attempts form
// the auditable processing history exposed via the API.
type Attempt struct {
	ID            uuid.UUID     `json:"id"`
	EventID       uuid.UUID     `json:"event_id"`
	AttemptNumber int           `json:"attempt_number"`
	Status        AttemptStatus `json:"status"`
	ErrorType     *string       `json:"error_type,omitempty"`
	ErrorMessage  *string       `json:"error_message,omitempty"`
	StartedAt     time.Time     `json:"started_at"`
	FinishedAt    *time.Time    `json:"finished_at,omitempty"`
	WorkerID      *string       `json:"worker_id,omitempty"`
	CreatedAt     time.Time     `json:"created_at"`
}
