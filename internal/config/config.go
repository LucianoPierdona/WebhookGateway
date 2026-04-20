package config

import (
	"errors"
	"fmt"
	"os"
	"runtime"
	"strconv"
	"strings"
	"time"

	"webhook-gateway/internal/queue"
)

type Config struct {
	Port                       string
	DatabaseURL                string
	StripeWebhookSecret        string
	RoutefusionWebhookSecret   string
	QueueBackend               string
	AWSRegion                  string
	AWSEndpointURL             string
	SQSQueueURL                string
	SQSBatchSize               int
	SQSFlushInterval           time.Duration
	SQSPublishWorkers          int
	LogHTTPRequests            bool
	LogConsumedEvents          bool
	RequestBodyLimitBytes      int64
	IngressEnqueueTimeout      time.Duration
	IngressQueueCapacity       int
	QueueCapacity              int
	ProcessorWorkers           int
	ConsumerWorkers            int
	StripeSignatureTolerance   time.Duration
	IdempotencyTTL             time.Duration
	IdempotencyCleanupInterval time.Duration
	HTTPReadHeaderTimeout      time.Duration
	HTTPReadTimeout            time.Duration
	HTTPWriteTimeout           time.Duration
	HTTPIdleTimeout            time.Duration
	ShutdownTimeout            time.Duration
	PostgresMaxConns           int32
	PostgresMinConns           int32
	PostgresMaxConnLifetime    time.Duration
	PostgresHealthCheckPeriod  time.Duration
}

func Load() (Config, error) {
	requestBodyLimitBytes, err := envInt64("REQUEST_BODY_LIMIT_BYTES", 1<<20)
	if err != nil {
		return Config{}, err
	}
	ingressEnqueueTimeout, err := envDuration("INGRESS_ENQUEUE_TIMEOUT", 250*time.Millisecond)
	if err != nil {
		return Config{}, err
	}
	queueCapacity, err := envInt("QUEUE_CAPACITY", 65536)
	if err != nil {
		return Config{}, err
	}
	sqsBatchSize, err := envInt("SQS_BATCH_SIZE", 10)
	if err != nil {
		return Config{}, err
	}
	sqsPublishWorkers, err := envInt("SQS_PUBLISH_WORKERS", runtime.GOMAXPROCS(0))
	if err != nil {
		return Config{}, err
	}
	ingressQueueCapacity, err := envInt("INGRESS_QUEUE_CAPACITY", 131072)
	if err != nil {
		return Config{}, err
	}
	processorWorkers, err := envInt("PROCESSOR_WORKERS", runtime.GOMAXPROCS(0)*4)
	if err != nil {
		return Config{}, err
	}
	consumerWorkers, err := envInt("CONSUMER_WORKERS", runtime.GOMAXPROCS(0))
	if err != nil {
		return Config{}, err
	}
	stripeSignatureTolerance, err := envDuration("STRIPE_SIGNATURE_TOLERANCE", 5*time.Minute)
	if err != nil {
		return Config{}, err
	}
	idempotencyTTL, err := envDuration("IDEMPOTENCY_TTL", 168*time.Hour)
	if err != nil {
		return Config{}, err
	}
	idempotencyCleanupInterval, err := envDuration("IDEMPOTENCY_CLEANUP_INTERVAL", time.Hour)
	if err != nil {
		return Config{}, err
	}
	httpReadHeaderTimeout, err := envDuration("HTTP_READ_HEADER_TIMEOUT", 2*time.Second)
	if err != nil {
		return Config{}, err
	}
	httpReadTimeout, err := envDuration("HTTP_READ_TIMEOUT", 10*time.Second)
	if err != nil {
		return Config{}, err
	}
	httpWriteTimeout, err := envDuration("HTTP_WRITE_TIMEOUT", 15*time.Second)
	if err != nil {
		return Config{}, err
	}
	httpIdleTimeout, err := envDuration("HTTP_IDLE_TIMEOUT", 60*time.Second)
	if err != nil {
		return Config{}, err
	}
	shutdownTimeout, err := envDuration("SHUTDOWN_TIMEOUT", 10*time.Second)
	if err != nil {
		return Config{}, err
	}
	sqsFlushInterval, err := envDuration("SQS_FLUSH_INTERVAL", 250*time.Millisecond)
	if err != nil {
		return Config{}, err
	}
	postgresMaxConns, err := envInt("PG_MAX_CONNS", 64)
	if err != nil {
		return Config{}, err
	}
	postgresMinConns, err := envInt("PG_MIN_CONNS", 4)
	if err != nil {
		return Config{}, err
	}
	postgresMaxConnLifetime, err := envDuration("PG_MAX_CONN_LIFETIME", 30*time.Minute)
	if err != nil {
		return Config{}, err
	}
	postgresHealthCheckPeriod, err := envDuration("PG_HEALTH_CHECK_PERIOD", 30*time.Second)
	if err != nil {
		return Config{}, err
	}
	logConsumedEvents, err := envBool("LOG_CONSUMED_EVENTS", true)
	if err != nil {
		return Config{}, err
	}
	logHTTPRequests, err := envBool("LOG_HTTP_REQUESTS", false)
	if err != nil {
		return Config{}, err
	}

	cfg := Config{
		Port:                       envString("PORT", "8080"),
		DatabaseURL:                strings.TrimSpace(os.Getenv("DATABASE_URL")),
		StripeWebhookSecret:        strings.TrimSpace(os.Getenv("STRIPE_WEBHOOK_SECRET")),
		RoutefusionWebhookSecret:   strings.TrimSpace(os.Getenv("ROUTEFUSION_WEBHOOK_SECRET")),
		QueueBackend:               envString("QUEUE_BACKEND", "memory"),
		AWSRegion:                  strings.TrimSpace(os.Getenv("AWS_REGION")),
		AWSEndpointURL:             strings.TrimSpace(os.Getenv("AWS_ENDPOINT_URL")),
		SQSQueueURL:                strings.TrimSpace(os.Getenv("SQS_QUEUE_URL")),
		SQSBatchSize:               sqsBatchSize,
		SQSFlushInterval:           sqsFlushInterval,
		SQSPublishWorkers:          sqsPublishWorkers,
		LogHTTPRequests:            logHTTPRequests,
		LogConsumedEvents:          logConsumedEvents,
		RequestBodyLimitBytes:      requestBodyLimitBytes,
		IngressEnqueueTimeout:      ingressEnqueueTimeout,
		IngressQueueCapacity:       ingressQueueCapacity,
		QueueCapacity:              queueCapacity,
		ProcessorWorkers:           processorWorkers,
		ConsumerWorkers:            consumerWorkers,
		StripeSignatureTolerance:   stripeSignatureTolerance,
		IdempotencyTTL:             idempotencyTTL,
		IdempotencyCleanupInterval: idempotencyCleanupInterval,
		HTTPReadHeaderTimeout:      httpReadHeaderTimeout,
		HTTPReadTimeout:            httpReadTimeout,
		HTTPWriteTimeout:           httpWriteTimeout,
		HTTPIdleTimeout:            httpIdleTimeout,
		ShutdownTimeout:            shutdownTimeout,
		PostgresMaxConns:           int32(postgresMaxConns),
		PostgresMinConns:           int32(postgresMinConns),
		PostgresMaxConnLifetime:    postgresMaxConnLifetime,
		PostgresHealthCheckPeriod:  postgresHealthCheckPeriod,
	}

	var validationErr error
	if cfg.DatabaseURL == "" {
		validationErr = errors.Join(validationErr, errors.New("DATABASE_URL is required"))
	}
	if cfg.StripeWebhookSecret == "" {
		validationErr = errors.Join(validationErr, errors.New("STRIPE_WEBHOOK_SECRET is required"))
	}
	if cfg.RoutefusionWebhookSecret == "" {
		validationErr = errors.Join(validationErr, errors.New("ROUTEFUSION_WEBHOOK_SECRET is required"))
	}
	if cfg.RequestBodyLimitBytes <= 0 {
		validationErr = errors.Join(validationErr, errors.New("REQUEST_BODY_LIMIT_BYTES must be greater than 0"))
	}
	if cfg.IngressEnqueueTimeout <= 0 {
		validationErr = errors.Join(validationErr, errors.New("INGRESS_ENQUEUE_TIMEOUT must be greater than 0"))
	}
	if cfg.QueueBackend != "memory" && cfg.QueueBackend != "sqs" {
		validationErr = errors.Join(validationErr, errors.New("QUEUE_BACKEND must be either memory or sqs"))
	}
	if cfg.QueueCapacity <= 0 {
		validationErr = errors.Join(validationErr, errors.New("QUEUE_CAPACITY must be greater than 0"))
	}
	if cfg.IngressQueueCapacity <= 0 {
		validationErr = errors.Join(validationErr, errors.New("INGRESS_QUEUE_CAPACITY must be greater than 0"))
	}
	if cfg.ProcessorWorkers <= 0 {
		validationErr = errors.Join(validationErr, errors.New("PROCESSOR_WORKERS must be greater than 0"))
	}
	if cfg.ConsumerWorkers <= 0 {
		validationErr = errors.Join(validationErr, errors.New("CONSUMER_WORKERS must be greater than 0"))
	}
	if cfg.StripeSignatureTolerance <= 0 {
		validationErr = errors.Join(validationErr, errors.New("STRIPE_SIGNATURE_TOLERANCE must be greater than 0"))
	}
	if cfg.IdempotencyTTL <= 0 {
		validationErr = errors.Join(validationErr, errors.New("IDEMPOTENCY_TTL must be greater than 0"))
	}
	if cfg.IdempotencyCleanupInterval <= 0 {
		validationErr = errors.Join(validationErr, errors.New("IDEMPOTENCY_CLEANUP_INTERVAL must be greater than 0"))
	}
	if cfg.PostgresMinConns < 0 {
		validationErr = errors.Join(validationErr, errors.New("PG_MIN_CONNS must be 0 or greater"))
	}
	if cfg.PostgresMaxConns <= 0 {
		validationErr = errors.Join(validationErr, errors.New("PG_MAX_CONNS must be greater than 0"))
	}
	if cfg.PostgresMinConns > cfg.PostgresMaxConns {
		validationErr = errors.Join(validationErr, errors.New("PG_MIN_CONNS cannot be greater than PG_MAX_CONNS"))
	}
	if cfg.QueueBackend == "sqs" {
		if cfg.AWSRegion == "" {
			validationErr = errors.Join(validationErr, errors.New("AWS_REGION is required when QUEUE_BACKEND=sqs"))
		}
		if cfg.SQSQueueURL == "" {
			validationErr = errors.Join(validationErr, errors.New("SQS_QUEUE_URL is required when QUEUE_BACKEND=sqs"))
		}
		if cfg.SQSBatchSize <= 0 || cfg.SQSBatchSize > queue.MaxSQSBatchSize {
			validationErr = errors.Join(validationErr, fmt.Errorf("SQS_BATCH_SIZE must be between 1 and %d", queue.MaxSQSBatchSize))
		}
		if cfg.SQSFlushInterval <= 0 {
			validationErr = errors.Join(validationErr, errors.New("SQS_FLUSH_INTERVAL must be greater than 0"))
		}
		if cfg.SQSPublishWorkers <= 0 {
			validationErr = errors.Join(validationErr, errors.New("SQS_PUBLISH_WORKERS must be greater than 0"))
		}
	}

	if validationErr != nil {
		return Config{}, validationErr
	}

	return cfg, nil
}

func (c Config) HTTPAddr() string {
	if strings.HasPrefix(c.Port, ":") {
		return c.Port
	}

	return ":" + c.Port
}

func envString(key, fallback string) string {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return fallback
	}

	return value
}

func envInt(key string, fallback int) (int, error) {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return fallback, nil
	}

	parsed, err := strconv.Atoi(value)
	if err != nil {
		return 0, fmt.Errorf("invalid integer for %s: %w", key, err)
	}

	return parsed, nil
}

func envInt64(key string, fallback int64) (int64, error) {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return fallback, nil
	}

	parsed, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid int64 for %s: %w", key, err)
	}

	return parsed, nil
}

func envDuration(key string, fallback time.Duration) (time.Duration, error) {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return fallback, nil
	}

	parsed, err := time.ParseDuration(value)
	if err != nil {
		return 0, fmt.Errorf("invalid duration for %s: %w", key, err)
	}

	return parsed, nil
}

func envBool(key string, fallback bool) (bool, error) {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return fallback, nil
	}

	parsed, err := strconv.ParseBool(value)
	if err != nil {
		return false, fmt.Errorf("invalid boolean for %s: %w", key, err)
	}

	return parsed, nil
}
