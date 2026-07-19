package domain

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

// Event is the durable representation of a unit of work. PostgreSQL is the source
// of truth; the Kafka envelope carries only enough to reload this row.
type Event struct {
	ID             uuid.UUID       `json:"id"`
	Type           string          `json:"type"`
	Payload        json.RawMessage `json:"payload"`
	Status         Status          `json:"status"`
	IdempotencyKey *string         `json:"idempotency_key,omitempty"`

	ScheduledAt   *time.Time `json:"scheduled_at,omitempty"`
	NextAttemptAt *time.Time `json:"next_attempt_at,omitempty"`

	RetryCount int `json:"retry_count"`
	MaxRetries int `json:"max_retries"`

	LastError *string `json:"last_error,omitempty"`

	LockedAt *time.Time `json:"-"`
	LockedBy *string    `json:"-"`

	PublishedAt         *time.Time `json:"published_at,omitempty"`
	ProcessingStartedAt *time.Time `json:"processing_started_at,omitempty"`
	ProcessedAt         *time.Time `json:"processed_at,omitempty"`
	CancelledAt         *time.Time `json:"cancelled_at,omitempty"`

	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

// RetriesExhausted reports whether the event has used up its retry budget.
func (e Event) RetriesExhausted() bool {
	return e.RetryCount >= e.MaxRetries
}
