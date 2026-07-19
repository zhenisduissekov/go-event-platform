package domain

import "errors"

// Sentinel errors used across layers so callers can branch without importing the
// database driver.
var (
	// ErrNotFound is returned when an event does not exist.
	ErrNotFound = errors.New("event not found")

	// ErrConflict is returned when an operation is not valid for the event's
	// current state (e.g. cancelling a processing event) or an idempotency
	// conflict occurs.
	ErrConflict = errors.New("conflict")

	// ErrInvalidTransition is returned when a status change is not allowed.
	ErrInvalidTransition = errors.New("invalid status transition")
)
