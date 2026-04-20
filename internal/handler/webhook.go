package handler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"go.uber.org/zap"

	"webhook-gateway/internal/ingress"
	"webhook-gateway/internal/requestid"
	"webhook-gateway/internal/telemetry"
	"webhook-gateway/internal/verifier"
)

var acceptedResponse = []byte("{\"status\":\"accepted\"}\n")

type providerHandler struct {
	provider       string
	logger         *zap.Logger
	bodyLimitBytes int64
	enqueueTimeout time.Duration
	verifier       verifier.Verifier
	ingress        ingress.Publisher
}

func newProviderHandler(
	provider string,
	logger *zap.Logger,
	bodyLimitBytes int64,
	enqueueTimeout time.Duration,
	verifier verifier.Verifier,
	ingress ingress.Publisher,
) http.Handler {
	return &providerHandler{
		provider:       provider,
		logger:         logger.With(zap.String("provider", provider)),
		bodyLimitBytes: bodyLimitBytes,
		enqueueTimeout: enqueueTimeout,
		verifier:       verifier,
		ingress:        ingress,
	}
}

func (h *providerHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"status": "method_not_allowed"})
		return
	}

	body, err := h.readBody(w, r)
	if err != nil {
		h.logger.Warn("read request body", zap.Error(err))
		return
	}

	if err := h.verifier.Verify(r.Header, body); err != nil {
		h.logger.Warn("verify signature", zap.Error(err))
		telemetry.AddSignatureFailure(h.provider)
		writeJSON(w, http.StatusUnauthorized, map[string]string{"status": "invalid_signature"})
		return
	}

	envelope := ingress.Envelope{
		Provider:   h.provider,
		Body:       body,
		ReceivedAt: time.Now().UTC(),
		RequestID:  requestid.FromContext(r.Context()),
	}

	publishCtx, cancel := context.WithTimeout(r.Context(), h.enqueueTimeout)
	defer cancel()

	if err := h.ingress.Publish(publishCtx, envelope); err != nil {
		h.logger.Error("publish ingress envelope", zap.Error(err))
		status := "queue_unavailable"
		if errors.Is(err, context.DeadlineExceeded) {
			status = "ingress_backpressure"
		}
		if errors.Is(err, ingress.ErrQueueClosed) {
			status = "queue_unavailable"
		}
		telemetry.AddIngressPublishError(status)
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": status})
		return
	}

	writeStaticJSON(w, http.StatusAccepted, acceptedResponse)
}

func (h *providerHandler) readBody(w http.ResponseWriter, r *http.Request) ([]byte, error) {
	reader := http.MaxBytesReader(w, r.Body, h.bodyLimitBytes)
	defer reader.Close()

	body, err := io.ReadAll(reader)
	if err != nil {
		var maxBytesErr *http.MaxBytesError
		if errors.As(err, &maxBytesErr) {
			writeJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"status": "payload_too_large"})
			return nil, fmt.Errorf("body exceeds limit of %d bytes", maxBytesErr.Limit)
		}

		writeJSON(w, http.StatusBadRequest, map[string]string{"status": "invalid_body"})
		return nil, fmt.Errorf("read body: %w", err)
	}

	return body, nil
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeStaticJSON(w http.ResponseWriter, status int, body []byte) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(body)
}
