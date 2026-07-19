package domain

import "time"

// ErrorClass categorises a processing failure to decide whether to retry.
type ErrorClass string

const (
	ClassTransient ErrorClass = "transient" // retryable (timeouts, 5xx, 429, downstream flaps)
	ClassPermanent ErrorClass = "permanent" // not retryable (bad payload, unsupported type, 4xx)
)

// backoffSchedule is the delay before retry N (1-indexed): 5s, 30s, 2m
// (PLAN.md §11, §28). Retries beyond the schedule reuse the final delay.
var backoffSchedule = []time.Duration{
	5 * time.Second,
	30 * time.Second,
	2 * time.Minute,
}

// Backoff returns the delay before the given 1-indexed retry attempt. Attempts
// past the schedule length clamp to the last (longest) delay.
func Backoff(retryNumber int) time.Duration {
	if retryNumber < 1 {
		retryNumber = 1
	}
	if retryNumber > len(backoffSchedule) {
		retryNumber = len(backoffSchedule)
	}
	return backoffSchedule[retryNumber-1]
}

// RetryDecision describes what to do with an event after a failed attempt.
type RetryDecision struct {
	Retry      bool          // true => reschedule; false => dead-letter
	NextIn     time.Duration // delay until the next attempt (only when Retry)
	DeadLetter bool          // true => move to dead_letter (terminal)
}

// DecideRetry determines the fate of an event after a failed attempt.
//   - permanent errors go straight to dead-letter (no retry),
//   - transient errors retry until max_retries is reached, then dead-letter.
//
// retryCountAfter is the event's retry_count AFTER incrementing for this failure.
func DecideRetry(class ErrorClass, retryCountAfter, maxRetries int) RetryDecision {
	if class == ClassPermanent {
		return RetryDecision{DeadLetter: true}
	}
	if retryCountAfter > maxRetries {
		return RetryDecision{DeadLetter: true}
	}
	return RetryDecision{Retry: true, NextIn: Backoff(retryCountAfter)}
}
