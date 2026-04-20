package handler

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"go.uber.org/zap"

	"webhook-gateway/internal/ingress"
)

type stubVerifier struct {
	err error
}

func (s stubVerifier) Verify(_ http.Header, _ []byte) error {
	return s.err
}

type stubIngressPublisher struct {
	published bool
	err       error
	last      ingress.Envelope
}

func (s *stubIngressPublisher) Publish(_ context.Context, envelope ingress.Envelope) error {
	s.published = true
	s.last = envelope
	return s.err
}

func TestProviderHandlerPublishesAcceptedEnvelope(t *testing.T) {
	t.Parallel()

	publisher := &stubIngressPublisher{}
	handler := newProviderHandler(
		"stripe",
		zap.NewNop(),
		1024,
		time.Second,
		stubVerifier{},
		publisher,
	)

	req := httptest.NewRequest(http.MethodPost, "/webhooks/stripe", strings.NewReader(`{"id":"evt_123"}`))
	res := httptest.NewRecorder()

	handler.ServeHTTP(res, req)

	if res.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want %d", res.Code, http.StatusAccepted)
	}
	if !publisher.published {
		t.Fatal("publisher.Publish() was not called, want true")
	}
	if publisher.last.Provider != "stripe" {
		t.Fatalf("publisher.last.Provider = %q, want %q", publisher.last.Provider, "stripe")
	}
	if publisher.last.Header != nil {
		t.Fatalf("publisher.last.Header = %v, want nil", publisher.last.Header)
	}
}

func TestProviderHandlerRejectsLargePayload(t *testing.T) {
	t.Parallel()

	handler := newProviderHandler(
		"stripe",
		zap.NewNop(),
		4,
		time.Second,
		stubVerifier{},
		&stubIngressPublisher{},
	)

	req := httptest.NewRequest(http.MethodPost, "/webhooks/stripe", strings.NewReader(`{"id":"evt_123"}`))
	res := httptest.NewRecorder()

	handler.ServeHTTP(res, req)

	if res.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d, want %d", res.Code, http.StatusRequestEntityTooLarge)
	}
}

func TestProviderHandlerRejectsBadSignature(t *testing.T) {
	t.Parallel()

	handler := newProviderHandler(
		"stripe",
		zap.NewNop(),
		1024,
		time.Second,
		stubVerifier{err: errors.New("bad signature")},
		&stubIngressPublisher{},
	)

	req := httptest.NewRequest(http.MethodPost, "/webhooks/stripe", strings.NewReader(`{"id":"evt_123"}`))
	res := httptest.NewRecorder()

	handler.ServeHTTP(res, req)

	if res.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want %d", res.Code, http.StatusUnauthorized)
	}
}

func TestProviderHandlerReturnsServiceUnavailableWhenIngressPublishFails(t *testing.T) {
	t.Parallel()

	handler := newProviderHandler(
		"stripe",
		zap.NewNop(),
		1024,
		time.Second,
		stubVerifier{},
		&stubIngressPublisher{err: ingress.ErrQueueClosed},
	)

	req := httptest.NewRequest(http.MethodPost, "/webhooks/stripe", strings.NewReader(`{"id":"evt_123"}`))
	res := httptest.NewRecorder()

	handler.ServeHTTP(res, req)

	if res.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want %d", res.Code, http.StatusServiceUnavailable)
	}
}
