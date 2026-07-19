package handler

import (
	"context"
	"encoding/json"
	"log/slog"
	"time"

	"github.com/zhenisduissekov/go-event-platform/internal/domain"
)

// EmailPayload is the accepted shape for email.notification events. The `fail`,
// `fail_times`, and `sleep_ms` fields are test hooks that let the demo exercise
// success, transient-retry, and permanent-DLQ paths without a real mail provider
// (PLAN.md §13, §28 "include success, transient failure, retry, and DLQ").
type EmailPayload struct {
	To        string `json:"to"`
	Subject   string `json:"subject"`
	Fail      string `json:"fail"`       // "", "transient", or "permanent"
	FailTimes int    `json:"fail_times"` // for "transient": fail attempts 1..FailTimes
	SleepMS   int    `json:"sleep_ms"`   // simulated work duration
}

// EmailHandler simulates sending an email notification.
type EmailHandler struct {
	log *slog.Logger
}

// NewEmailHandler builds the simulated email handler.
func NewEmailHandler(log *slog.Logger) *EmailHandler { return &EmailHandler{log: log} }

// Handle validates the payload and simulates delivery, honouring test flags.
func (h *EmailHandler) Handle(ctx context.Context, e domain.Event) error {
	var p EmailPayload
	if err := json.Unmarshal(e.Payload, &p); err != nil {
		return Permanent("invalid email payload: " + err.Error())
	}
	if p.To == "" {
		return Permanent("missing recipient (to)")
	}

	if p.SleepMS > 0 {
		select {
		case <-time.After(time.Duration(p.SleepMS) * time.Millisecond):
		case <-ctx.Done():
			return Transient("cancelled during processing: " + ctx.Err().Error())
		}
	}

	attempt := e.RetryCount + 1
	switch p.Fail {
	case "permanent":
		return Permanent("simulated permanent failure")
	case "transient":
		// Fail on early attempts, then succeed — demonstrates retry recovery.
		if p.FailTimes == 0 || attempt <= p.FailTimes {
			return Transient("simulated transient failure on attempt " + itoa(attempt))
		}
	}

	h.log.Info("email delivered (simulated)",
		"event_id", e.ID, "to", p.To, "subject", p.Subject, "attempt", attempt)
	return nil
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var b [20]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		b[i] = '-'
	}
	return string(b[i:])
}
