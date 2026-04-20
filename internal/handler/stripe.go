package handler

import (
	"net/http"
	"time"

	"go.uber.org/zap"

	"webhook-gateway/internal/ingress"
	"webhook-gateway/internal/verifier"
)

func NewStripe(
	logger *zap.Logger,
	ingressQueue ingress.Publisher,
	secret string,
	bodyLimitBytes int64,
	enqueueTimeout time.Duration,
	signatureTolerance time.Duration,
) http.Handler {
	return newProviderHandler(
		"stripe",
		logger,
		bodyLimitBytes,
		enqueueTimeout,
		verifier.NewStripe(secret, signatureTolerance),
		ingressQueue,
	)
}
