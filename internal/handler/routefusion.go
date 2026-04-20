package handler

import (
	"net/http"
	"time"

	"go.uber.org/zap"

	"webhook-gateway/internal/ingress"
	"webhook-gateway/internal/verifier"
)

func NewRoutefusion(
	logger *zap.Logger,
	ingressQueue ingress.Publisher,
	secret string,
	bodyLimitBytes int64,
	enqueueTimeout time.Duration,
) http.Handler {
	return newProviderHandler(
		"routefusion",
		logger,
		bodyLimitBytes,
		enqueueTimeout,
		verifier.NewRoutefusion(secret),
		ingressQueue,
	)
}
