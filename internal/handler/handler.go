// Package handler defines the event-processing interface and the built-in
// handlers (PLAN.md §13). The MVP ships one simulated handler: email.notification.
package handler

import (
	"context"

	"github.com/zhenisduissekov/go-event-platform/internal/domain"
)

// Handler processes a single event. Returning a *Error lets the worker classify
// the failure as transient (retry) or permanent (dead-letter). Any other error
// is treated as transient.
type Handler interface {
	Handle(ctx context.Context, e domain.Event) error
}

// Error is a classified handler failure.
type Error struct {
	Class domain.ErrorClass
	Msg   string
}

func (e *Error) Error() string { return e.Msg }

// Transient builds a retryable error.
func Transient(msg string) *Error { return &Error{Class: domain.ClassTransient, Msg: msg} }

// Permanent builds a non-retryable error.
func Permanent(msg string) *Error { return &Error{Class: domain.ClassPermanent, Msg: msg} }

// Registry maps event types to handlers.
type Registry struct {
	handlers map[string]Handler
}

// NewRegistry builds an empty registry.
func NewRegistry() *Registry { return &Registry{handlers: map[string]Handler{}} }

// Register associates a handler with an event type.
func (r *Registry) Register(eventType string, h Handler) { r.handlers[eventType] = h }

// Get returns the handler for an event type, or false if unsupported.
func (r *Registry) Get(eventType string) (Handler, bool) {
	h, ok := r.handlers[eventType]
	return h, ok
}
