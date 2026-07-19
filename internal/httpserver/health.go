// Package httpserver provides a small HTTP server with graceful shutdown and the
// standard health/metrics endpoints used by every binary (PLAN.md §15).
package httpserver

import (
	"context"
	"encoding/json"
	"net/http"
	"time"
)

// ReadyCheck reports whether a dependency is ready. A non-nil error means not
// ready. Liveness deliberately does NOT run these (PLAN.md §15: "Liveness should
// avoid expensive dependency checks").
type ReadyCheck func(ctx context.Context) error

// NewMux builds a fresh mux with only the health/metrics endpoints. Used by
// services that expose nothing else (worker, publisher).
func NewMux(checks map[string]ReadyCheck, metrics http.Handler) *http.ServeMux {
	mux := http.NewServeMux()
	RegisterHealth(mux, checks, metrics)
	return mux
}

// RegisterHealth adds the standard endpoints to an existing mux, so a service
// (e.g. the API) can serve them alongside its own routes:
//
//	GET /health/live   — process is up (always 200 unless the process is dead)
//	GET /health/ready  — all readiness checks pass, else 503
//	GET /metrics       — Prometheus metrics (or a placeholder if metrics is nil)
//
// checks may be nil/empty (readiness then always succeeds). metrics may be nil.
func RegisterHealth(mux *http.ServeMux, checks map[string]ReadyCheck, metrics http.Handler) {
	mux.HandleFunc("GET /health/live", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "alive"})
	})

	mux.HandleFunc("GET /health/ready", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()

		results := make(map[string]string, len(checks))
		ready := true
		for name, check := range checks {
			if err := check(ctx); err != nil {
				ready = false
				results[name] = err.Error()
			} else {
				results[name] = "ok"
			}
		}

		status := http.StatusOK
		if !ready {
			status = http.StatusServiceUnavailable
		}
		writeJSON(w, status, map[string]any{"ready": ready, "checks": results})
	})

	if metrics != nil {
		mux.Handle("GET /metrics", metrics)
	} else {
		mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
			_, _ = w.Write([]byte("# metrics not configured\n"))
		})
	}
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}
