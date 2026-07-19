// Package observability provides structured logging and (in later milestones)
// metrics helpers shared across binaries. See PLAN.md §15.
package observability

import (
	"log/slog"
	"os"
)

// NewLogger returns a JSON structured logger at the given level, tagged with the
// service name. Unknown levels fall back to info.
func NewLogger(service, level string) *slog.Logger {
	var lvl slog.Level
	switch level {
	case "debug":
		lvl = slog.LevelDebug
	case "warn":
		lvl = slog.LevelWarn
	case "error":
		lvl = slog.LevelError
	default:
		lvl = slog.LevelInfo
	}

	h := slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: lvl})
	return slog.New(h).With("service", service)
}
