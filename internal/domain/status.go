// Package domain holds the core types and rules of the event platform: the event
// aggregate, its status machine, processing attempts, and error classification.
// It has no external dependencies (PLAN.md §4.10 — every decision explainable).
package domain

// Status is the lifecycle state of an event. The canonical machine is documented
// in docs/MILESTONE-0-DESIGN-REVIEW.md §4. The `failed` state from the original
// plan was intentionally dropped (design review C3).
type Status string

const (
	StatusScheduled      Status = "scheduled"       // future event, awaiting its scheduled_at
	StatusPendingPublish Status = "pending_publish" // due, claimed for publication
	StatusQueued         Status = "queued"          // published to Kafka, awaiting a worker
	StatusProcessing     Status = "processing"      // claimed by a worker
	StatusRetryScheduled Status = "retry_scheduled" // transient failure, awaiting next_attempt_at
	StatusProcessed      Status = "processed"       // terminal success
	StatusDeadLetter     Status = "dead_letter"     // terminal failure (exhausted/permanent)
	StatusCancelled      Status = "cancelled"       // terminal, cancelled by client
)

// allowedTransitions maps each status to the set of statuses it may move to.
var allowedTransitions = map[Status]map[Status]bool{
	StatusScheduled: {
		StatusPendingPublish: true,
		StatusCancelled:      true,
	},
	StatusPendingPublish: {
		StatusQueued: true,
		// stays pending_publish on publish failure (recovered by the publisher)
	},
	StatusQueued: {
		StatusProcessing: true,
	},
	StatusProcessing: {
		StatusProcessed:      true,
		StatusRetryScheduled: true,
		StatusDeadLetter:     true,
	},
	StatusRetryScheduled: {
		StatusPendingPublish: true,
		StatusCancelled:      true,
	},
	// terminal states have no outgoing transitions
	StatusProcessed:  {},
	StatusDeadLetter: {},
	StatusCancelled:  {},
}

// IsValid reports whether s is a known status.
func (s Status) IsValid() bool {
	_, ok := allowedTransitions[s]
	return ok
}

// IsTerminal reports whether s has no outgoing transitions.
func (s Status) IsTerminal() bool {
	switch s {
	case StatusProcessed, StatusDeadLetter, StatusCancelled:
		return true
	default:
		return false
	}
}

// CanTransition reports whether an event may move from s to next.
func (s Status) CanTransition(next Status) bool {
	return allowedTransitions[s][next]
}

// CanCancel reports whether an event in status s may be cancelled. Only states
// that have not yet been published to Kafka are cancellable (design review C6).
func (s Status) CanCancel() bool {
	return s == StatusScheduled || s == StatusRetryScheduled
}
