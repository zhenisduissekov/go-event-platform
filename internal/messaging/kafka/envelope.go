// Package kafka provides the event envelope plus thin producer/consumer wrappers
// over franz-go (PLAN.md §6.4, §9).
package kafka

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"

	"github.com/zhenisduissekov/go-event-platform/internal/domain"
)

// Envelope is the Kafka message body. It carries the event ID so the worker can
// reload authoritative state from PostgreSQL; payload/attempt are informational
// (design review C7).
type Envelope struct {
	EventID    uuid.UUID       `json:"event_id"`
	EventType  string          `json:"event_type"`
	Payload    json.RawMessage `json:"payload"`
	Attempt    int             `json:"attempt"`
	OccurredAt time.Time       `json:"occurred_at"`
	TraceID    string          `json:"trace_id,omitempty"`
	Version    int             `json:"version"`
}

// EnvelopeFromEvent builds an envelope for publishing an event.
func EnvelopeFromEvent(e domain.Event, occurredAt time.Time) Envelope {
	return Envelope{
		EventID:    e.ID,
		EventType:  e.Type,
		Payload:    e.Payload,
		Attempt:    e.RetryCount + 1,
		OccurredAt: occurredAt,
		Version:    1,
	}
}

// Marshal serialises the envelope.
func (e Envelope) Marshal() ([]byte, error) { return json.Marshal(e) }

// ParseEnvelope deserialises a Kafka record value.
func ParseEnvelope(b []byte) (Envelope, error) {
	var e Envelope
	err := json.Unmarshal(b, &e)
	return e, err
}

// DLQMessage is written to the dead-letter topic for exhausted/permanent failures.
type DLQMessage struct {
	Envelope  Envelope  `json:"envelope"`
	Reason    string    `json:"reason"`
	LastError string    `json:"last_error"`
	FailedAt  time.Time `json:"failed_at"`
}
