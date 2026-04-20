package main

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"go.uber.org/zap"
)

func TestNormalizeDatabaseURLForLocalNoTLSAddsEmptySSLRootCert(t *testing.T) {
	t.Parallel()

	input := "postgres://webhook:webhook@localhost:5432/webhook_gateway?sslmode=disable"
	got := normalizeDatabaseURLForLocalNoTLS(input)

	want := "postgres://webhook:webhook@localhost:5432/webhook_gateway?sslmode=disable&sslrootcert="
	if got != want {
		t.Fatalf("normalizeDatabaseURLForLocalNoTLS() = %q, want %q", got, want)
	}
}

func TestNormalizeDatabaseURLForLocalNoTLSLeavesRemoteHostUnchanged(t *testing.T) {
	t.Parallel()

	input := "postgres://webhook:webhook@db:5432/webhook_gateway?sslmode=disable"
	got := normalizeDatabaseURLForLocalNoTLS(input)

	if got != input {
		t.Fatalf("normalizeDatabaseURLForLocalNoTLS() = %q, want %q", got, input)
	}
}

func TestWithRecoveryReturnsInternalServerErrorOnPanic(t *testing.T) {
	t.Parallel()

	handler := withRecovery(zap.NewNop(), http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		panic("boom")
	}))

	req := httptest.NewRequest(http.MethodGet, "/panic", nil)
	res := httptest.NewRecorder()

	handler.ServeHTTP(res, req)

	if res.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want %d", res.Code, http.StatusInternalServerError)
	}
}

func TestWithRequestIDSetsResponseHeader(t *testing.T) {
	t.Parallel()

	handler := withRequestID(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("X-Request-ID"); got != "" {
			t.Fatalf("request header unexpectedly mutated: %q", got)
		}
		w.WriteHeader(http.StatusNoContent)
	}))

	req := httptest.NewRequest(http.MethodGet, "/health", nil)
	res := httptest.NewRecorder()

	handler.ServeHTTP(res, req)

	if res.Header().Get("X-Request-ID") == "" {
		t.Fatal("X-Request-ID response header is empty")
	}
}
