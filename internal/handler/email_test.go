package handler

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"testing"

	"github.com/zhenisduissekov/go-event-platform/internal/domain"
)

// quietLogger discards handler log output during tests.
func quietLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func evt(payload string, retryCount int) domain.Event {
	return domain.Event{Type: "email.notification", Payload: json.RawMessage(payload), RetryCount: retryCount}
}

func TestEmail_Success(t *testing.T) {
	h := NewEmailHandler(quietLogger())
	if err := h.Handle(context.Background(), evt(`{"to":"a@b.c","subject":"hi"}`, 0)); err != nil {
		t.Fatalf("expected success, got %v", err)
	}
}

func TestEmail_MissingRecipientIsPermanent(t *testing.T) {
	h := NewEmailHandler(quietLogger())
	err := h.Handle(context.Background(), evt(`{"subject":"hi"}`, 0))
	assertClass(t, err, domain.ClassPermanent)
}

func TestEmail_PermanentFlag(t *testing.T) {
	h := NewEmailHandler(quietLogger())
	err := h.Handle(context.Background(), evt(`{"to":"a@b.c","fail":"permanent"}`, 0))
	assertClass(t, err, domain.ClassPermanent)
}

func TestEmail_TransientThenSuccess(t *testing.T) {
	h := NewEmailHandler(quietLogger())
	// fail_times=2 => fail on attempts 1 and 2 (retryCount 0 and 1), succeed on 3.
	if err := h.Handle(context.Background(), evt(`{"to":"a@b.c","fail":"transient","fail_times":2}`, 0)); err == nil {
		t.Fatal("attempt 1 should fail")
	} else {
		assertClass(t, err, domain.ClassTransient)
	}
	if err := h.Handle(context.Background(), evt(`{"to":"a@b.c","fail":"transient","fail_times":2}`, 1)); err == nil {
		t.Fatal("attempt 2 should fail")
	}
	if err := h.Handle(context.Background(), evt(`{"to":"a@b.c","fail":"transient","fail_times":2}`, 2)); err != nil {
		t.Fatalf("attempt 3 should succeed, got %v", err)
	}
}

func assertClass(t *testing.T, err error, want domain.ErrorClass) {
	t.Helper()
	var he *Error
	if !errors.As(err, &he) {
		t.Fatalf("expected *handler.Error, got %T (%v)", err, err)
	}
	if he.Class != want {
		t.Errorf("class = %s, want %s", he.Class, want)
	}
}
