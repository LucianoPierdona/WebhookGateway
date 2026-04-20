package main

import (
	"context"
	"encoding/json"
	"errors"
	"expvar"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"runtime"
	"sync"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"

	"webhook-gateway/internal/config"
	"webhook-gateway/internal/handler"
	"webhook-gateway/internal/idempotency"
	"webhook-gateway/internal/ingress"
	"webhook-gateway/internal/pipeline"
	"webhook-gateway/internal/queue"
	"webhook-gateway/internal/requestid"
	"webhook-gateway/internal/telemetry"
	"webhook-gateway/migrations"
)

func main() {
	logger, err := zap.NewProduction()
	if err != nil {
		panic(fmt.Sprintf("create logger: %v", err))
	}
	defer func() {
		_ = logger.Sync()
	}()

	cfg, err := config.Load()
	if err != nil {
		logger.Fatal("load config", zap.Error(err))
	}

	rootCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := newPostgresPool(rootCtx, cfg)
	if err != nil {
		logger.Fatal("create postgres pool", zap.Error(err))
	}
	defer pool.Close()

	if err := pool.Ping(rootCtx); err != nil {
		logger.Fatal("ping postgres", zap.Error(err))
	}

	if err := runMigrations(rootCtx, pool); err != nil {
		logger.Fatal("run migrations", zap.Error(err))
	}

	store := idempotency.NewPostgresStore(pool)
	appCtx, appCancel := context.WithCancel(context.Background())
	defer appCancel()

	cleaner := idempotency.NewCleaner(logger, store, cfg.IdempotencyTTL, cfg.IdempotencyCleanupInterval)
	cleaner.Start(appCtx)

	ingressQueue := ingress.NewMemoryQueue(cfg.IngressQueueCapacity)
	eventPublisher, err := newEventPublisher(rootCtx, logger, cfg)
	if err != nil {
		logger.Fatal("create event publisher", zap.Error(err))
	}
	processor := pipeline.NewProcessor(logger, ingressQueue, store, eventPublisher)

	processor.Start(cfg.ProcessorWorkers)
	var consumers *consumerGroup
	if eventQueue, ok := eventPublisher.(*queue.MemoryQueue); ok {
		consumers = startConsumers(cfg.ConsumerWorkers, logger, eventQueue, cfg.LogConsumedEvents)
		telemetry.PublishQueueDepths(ingressQueue.Len, eventQueue.Len)
	} else {
		telemetry.PublishQueueDepths(ingressQueue.Len, nil)
	}

	mux := http.NewServeMux()
	mux.Handle("POST /webhooks/stripe", handler.NewStripe(
		logger,
		ingressQueue,
		cfg.StripeWebhookSecret,
		cfg.RequestBodyLimitBytes,
		cfg.IngressEnqueueTimeout,
		cfg.StripeSignatureTolerance,
	))
	mux.Handle("POST /webhooks/routefusion", handler.NewRoutefusion(
		logger,
		ingressQueue,
		cfg.RoutefusionWebhookSecret,
		cfg.RequestBodyLimitBytes,
		cfg.IngressEnqueueTimeout,
	))
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) {
		response := map[string]any{
			"status":              "ok",
			"queue_backend":       cfg.QueueBackend,
			"ingress_queue_depth": ingressQueue.Len(),
		}
		if eventQueue, ok := eventPublisher.(*queue.MemoryQueue); ok {
			response["event_queue_depth"] = eventQueue.Len()
		}
		writeJSON(w, http.StatusOK, response)
	})
	mux.Handle("GET /debug/vars", expvar.Handler())

	server := &http.Server{
		Addr: cfg.HTTPAddr(),
		Handler: withRecovery(logger,
			withRequestID(
				withRequestLogger(logger, mux, cfg.LogHTTPRequests),
			),
		),
		ReadHeaderTimeout: cfg.HTTPReadHeaderTimeout,
		ReadTimeout:       cfg.HTTPReadTimeout,
		WriteTimeout:      cfg.HTTPWriteTimeout,
		IdleTimeout:       cfg.HTTPIdleTimeout,
	}

	serverErrCh := make(chan error, 1)
	go func() {
		logger.Info(
			"server starting",
			zap.String("addr", server.Addr),
			zap.Int("gomaxprocs", runtime.GOMAXPROCS(0)),
			zap.Int("processor_workers", cfg.ProcessorWorkers),
			zap.Int("consumer_workers", cfg.ConsumerWorkers),
			zap.Int("ingress_queue_capacity", cfg.IngressQueueCapacity),
			zap.String("queue_backend", cfg.QueueBackend),
			zap.Int("queue_capacity", cfg.QueueCapacity),
			zap.Bool("log_http_requests", cfg.LogHTTPRequests),
			zap.Bool("log_consumed_events", cfg.LogConsumedEvents),
			zap.Int32("pg_max_conns", cfg.PostgresMaxConns),
		)

		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serverErrCh <- err
		}
	}()

	var serverRunErr error
	select {
	case serverRunErr = <-serverErrCh:
		logger.Error("server exited", zap.Error(serverRunErr))
	case <-rootCtx.Done():
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()

	if err := server.Shutdown(shutdownCtx); err != nil {
		logger.Error("graceful shutdown failed", zap.Error(err))
		if closeErr := server.Close(); closeErr != nil {
			logger.Error("force close failed", zap.Error(closeErr))
		}
	}
	if err := ingressQueue.Close(); err != nil {
		logger.Error("close ingress queue", zap.Error(err))
	}
	if err := processor.Wait(shutdownCtx); err != nil {
		logger.Error("drain processor", zap.Error(err))
	}
	if err := closeEventPublisher(shutdownCtx, eventPublisher); err != nil {
		logger.Error("close event publisher", zap.Error(err))
	}
	if consumers != nil {
		if err := consumers.Wait(shutdownCtx); err != nil {
			logger.Error("drain consumers", zap.Error(err))
		}
	}
	appCancel()
	if err := cleaner.Wait(shutdownCtx); err != nil {
		logger.Error("stop idempotency cleaner", zap.Error(err))
	}

	logger.Info("server stopped")
}

func newEventPublisher(ctx context.Context, logger *zap.Logger, cfg config.Config) (queue.Publisher, error) {
	switch cfg.QueueBackend {
	case "memory":
		return queue.NewMemoryQueue(cfg.QueueCapacity), nil
	case "sqs":
		return queue.NewSQSPublisher(ctx, logger, queue.SQSConfig{
			Region:        cfg.AWSRegion,
			EndpointURL:   cfg.AWSEndpointURL,
			QueueURL:      cfg.SQSQueueURL,
			BufferSize:    cfg.QueueCapacity,
			BatchSize:     cfg.SQSBatchSize,
			FlushInterval: cfg.SQSFlushInterval,
			Workers:       cfg.SQSPublishWorkers,
		})
	default:
		return nil, fmt.Errorf("unsupported queue backend %q", cfg.QueueBackend)
	}
}

func closeEventPublisher(ctx context.Context, publisher queue.Publisher) error {
	if closer, ok := publisher.(interface {
		Close(context.Context) error
	}); ok {
		return closer.Close(ctx)
	}
	if closer, ok := publisher.(interface {
		Close() error
	}); ok {
		return closer.Close()
	}

	return nil
}

func newPostgresPool(ctx context.Context, cfg config.Config) (*pgxpool.Pool, error) {
	poolConfig, err := pgxpool.ParseConfig(normalizeDatabaseURLForLocalNoTLS(cfg.DatabaseURL))
	if err != nil {
		return nil, fmt.Errorf("parse database url: %w", err)
	}

	poolConfig.MaxConns = cfg.PostgresMaxConns
	poolConfig.MinConns = cfg.PostgresMinConns
	poolConfig.MaxConnLifetime = cfg.PostgresMaxConnLifetime
	poolConfig.HealthCheckPeriod = cfg.PostgresHealthCheckPeriod

	pool, err := pgxpool.NewWithConfig(ctx, poolConfig)
	if err != nil {
		return nil, fmt.Errorf("new pool: %w", err)
	}

	return pool, nil
}

func normalizeDatabaseURLForLocalNoTLS(databaseURL string) string {
	parsedURL, err := url.Parse(databaseURL)
	if err != nil {
		return databaseURL
	}

	switch parsedURL.Scheme {
	case "postgres", "postgresql":
	default:
		return databaseURL
	}

	host := parsedURL.Hostname()
	if host == "" || !isLoopbackHost(host) {
		return databaseURL
	}

	query := parsedURL.Query()
	if query.Get("sslmode") != "disable" {
		return databaseURL
	}
	if _, present := query["sslrootcert"]; present {
		return databaseURL
	}

	query.Set("sslrootcert", "")
	parsedURL.RawQuery = query.Encode()
	return parsedURL.String()
}

func isLoopbackHost(host string) bool {
	if host == "localhost" {
		return true
	}

	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func runMigrations(ctx context.Context, pool *pgxpool.Pool) error {
	if err := migrations.Run(ctx, pool); err != nil {
		return fmt.Errorf("apply migrations: %w", err)
	}

	return nil
}

func startConsumers(workers int, logger *zap.Logger, eventQueue *queue.MemoryQueue, logConsumedEvents bool) *consumerGroup {
	if workers < 1 {
		workers = 1
	}

	group := &consumerGroup{}
	for i := 0; i < workers; i++ {
		workerID := i + 1
		group.wg.Add(1)
		go func() {
			defer group.wg.Done()
			workerLogger := logger.With(zap.Int("worker_id", workerID))

			for event := range eventQueue.Channel() {
				if !logConsumedEvents {
					continue
				}

				workerLogger.Info(
					"event received",
					zap.String("provider", event.Provider),
					zap.String("event_id", event.ID),
					zap.String("event_type", event.EventType),
					zap.Time("occurred_at", event.OccurredAt),
					zap.Int("payload_bytes", len(event.RawPayload)),
				)
			}
		}()
	}

	return group
}

func withRecovery(logger *zap.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if recovered := recover(); recovered != nil {
				logger.Error(
					"panic recovered",
					zap.Any("panic", recovered),
					zap.String("method", r.Method),
					zap.String("path", r.URL.Path),
					zap.Stack("stack"),
				)

				writeJSON(w, http.StatusInternalServerError, map[string]string{"status": "error"})
			}
		}()

		next.ServeHTTP(w, r)
	})
}

func withRequestLogger(logger *zap.Logger, next http.Handler, logHTTPRequests bool) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		startedAt := time.Now()
		recorder := &statusRecorder{ResponseWriter: w}

		next.ServeHTTP(recorder, r)

		status := recorder.Status()
		fields := []zap.Field{
			zap.String("request_id", requestid.FromContext(r.Context())),
			zap.String("method", r.Method),
			zap.String("path", r.URL.Path),
			zap.Int("status", status),
			zap.Duration("duration", time.Since(startedAt)),
			zap.String("remote_addr", r.RemoteAddr),
		}

		switch {
		case status >= http.StatusInternalServerError:
			logger.Error("http request", fields...)
		case status >= http.StatusBadRequest:
			logger.Warn("http request", fields...)
		case logHTTPRequests:
			logger.Info("http request", fields...)
		}
		telemetry.AddHTTPRequest(status)
	})
}

func withRequestID(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reqID := requestid.FromHeader(r.Header)
		if reqID == "" {
			reqID = requestid.New()
		}

		w.Header().Set("X-Request-ID", reqID)
		next.ServeHTTP(w, r.WithContext(requestid.WithContext(r.Context(), reqID)))
	})
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(status int) {
	r.status = status
	r.ResponseWriter.WriteHeader(status)
}

func (r *statusRecorder) Write(p []byte) (int, error) {
	if r.status == 0 {
		r.status = http.StatusOK
	}

	return r.ResponseWriter.Write(p)
}

func (r *statusRecorder) Status() int {
	if r.status == 0 {
		return http.StatusOK
	}

	return r.status
}

type consumerGroup struct {
	wg sync.WaitGroup
}

func (g *consumerGroup) Wait(ctx context.Context) error {
	done := make(chan struct{})
	go func() {
		g.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
