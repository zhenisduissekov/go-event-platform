package domain

import (
	"testing"
	"time"
)

func TestStatus_CanTransition(t *testing.T) {
	ok := []struct{ from, to Status }{
		{StatusScheduled, StatusPendingPublish},
		{StatusScheduled, StatusCancelled},
		{StatusPendingPublish, StatusQueued},
		{StatusQueued, StatusProcessing},
		{StatusProcessing, StatusProcessed},
		{StatusProcessing, StatusRetryScheduled},
		{StatusProcessing, StatusDeadLetter},
		{StatusRetryScheduled, StatusPendingPublish},
		{StatusRetryScheduled, StatusCancelled},
	}
	for _, c := range ok {
		if !c.from.CanTransition(c.to) {
			t.Errorf("expected %s -> %s to be allowed", c.from, c.to)
		}
	}

	bad := []struct{ from, to Status }{
		{StatusProcessed, StatusProcessing},     // terminal
		{StatusCancelled, StatusPendingPublish}, // terminal
		{StatusQueued, StatusProcessed},         // must go through processing
		{StatusScheduled, StatusProcessing},     // must be published first
		{StatusDeadLetter, StatusQueued},        // terminal
	}
	for _, c := range bad {
		if c.from.CanTransition(c.to) {
			t.Errorf("expected %s -> %s to be forbidden", c.from, c.to)
		}
	}
}

func TestStatus_IsTerminal(t *testing.T) {
	terminal := []Status{StatusProcessed, StatusDeadLetter, StatusCancelled}
	for _, s := range terminal {
		if !s.IsTerminal() {
			t.Errorf("%s should be terminal", s)
		}
	}
	nonTerminal := []Status{StatusScheduled, StatusPendingPublish, StatusQueued, StatusProcessing, StatusRetryScheduled}
	for _, s := range nonTerminal {
		if s.IsTerminal() {
			t.Errorf("%s should not be terminal", s)
		}
	}
}

func TestStatus_CanCancel(t *testing.T) {
	if !StatusScheduled.CanCancel() || !StatusRetryScheduled.CanCancel() {
		t.Error("scheduled and retry_scheduled must be cancellable")
	}
	for _, s := range []Status{StatusQueued, StatusProcessing, StatusProcessed, StatusDeadLetter, StatusPendingPublish} {
		if s.CanCancel() {
			t.Errorf("%s must not be cancellable", s)
		}
	}
}

func TestBackoff(t *testing.T) {
	cases := map[int]time.Duration{
		0: 5 * time.Second, // clamps up to 1
		1: 5 * time.Second,
		2: 30 * time.Second,
		3: 2 * time.Minute,
		4: 2 * time.Minute, // clamps to last
		9: 2 * time.Minute,
	}
	for in, want := range cases {
		if got := Backoff(in); got != want {
			t.Errorf("Backoff(%d) = %v, want %v", in, got, want)
		}
	}
}

func TestDecideRetry(t *testing.T) {
	// permanent -> dead letter regardless of budget
	if d := DecideRetry(ClassPermanent, 1, 3); !d.DeadLetter || d.Retry {
		t.Errorf("permanent should dead-letter, got %+v", d)
	}
	// transient within budget -> retry
	if d := DecideRetry(ClassTransient, 1, 3); !d.Retry || d.DeadLetter {
		t.Errorf("transient within budget should retry, got %+v", d)
	} else if d.NextIn != 5*time.Second {
		t.Errorf("first retry delay = %v, want 5s", d.NextIn)
	}
	// transient at the boundary (retryCountAfter == max) -> still retry
	if d := DecideRetry(ClassTransient, 3, 3); !d.Retry {
		t.Errorf("transient at max should still retry, got %+v", d)
	}
	// transient beyond budget -> dead letter
	if d := DecideRetry(ClassTransient, 4, 3); !d.DeadLetter || d.Retry {
		t.Errorf("transient beyond budget should dead-letter, got %+v", d)
	}
}

func TestEvent_RetriesExhausted(t *testing.T) {
	if !(Event{RetryCount: 3, MaxRetries: 3}).RetriesExhausted() {
		t.Error("3/3 should be exhausted")
	}
	if (Event{RetryCount: 2, MaxRetries: 3}).RetriesExhausted() {
		t.Error("2/3 should not be exhausted")
	}
}
