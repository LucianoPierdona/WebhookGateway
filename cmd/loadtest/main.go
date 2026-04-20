package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"webhook-gateway/internal/loadtest"
)

func main() {
	cfg, err := parseFlags()
	if err != nil {
		fmt.Fprintf(os.Stderr, "invalid load test config: %v\n", err)
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	result, err := loadtest.Run(ctx, cfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "load test failed: %v\n", err)
		os.Exit(1)
	}

	printSummary(os.Stdout, result)
}

func parseFlags() (loadtest.Config, error) {
	provider := flag.String("provider", "stripe", "provider to target: stripe or routefusion")
	baseURL := flag.String("base-url", envOrDefault("BASE_URL", "http://localhost:8080"), "base URL of the webhook gateway")
	total := flag.Int("total", 10000, "total number of requests to send")
	concurrency := flag.Int("concurrency", 100, "number of concurrent workers")
	timeout := flag.Duration("timeout", 10*time.Second, "per-request timeout")
	secret := flag.String("secret", "", "provider secret; defaults to provider-specific env var")
	mode := flag.String("mode", "unique", "request mode: unique or duplicate")

	flag.Parse()

	resolvedSecret := *secret
	if resolvedSecret == "" {
		resolvedSecret = defaultSecret(*provider)
	}

	return loadtest.Config{
		Provider:    *provider,
		BaseURL:     *baseURL,
		Secret:      resolvedSecret,
		Total:       *total,
		Concurrency: *concurrency,
		Timeout:     *timeout,
		Mode:        *mode,
	}, nil
}

func defaultSecret(provider string) string {
	switch provider {
	case loadtest.ProviderRoutefusion:
		return os.Getenv("ROUTEFUSION_WEBHOOK_SECRET")
	default:
		return os.Getenv("STRIPE_WEBHOOK_SECRET")
	}
}

func envOrDefault(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}

	return fallback
}

func printSummary(output *os.File, result loadtest.Result) {
	fmt.Fprintf(output, "provider:            %s\n", result.Provider)
	fmt.Fprintf(output, "mode:                %s\n", result.Mode)
	fmt.Fprintf(output, "target:              %s\n", result.TargetURL)
	fmt.Fprintf(output, "total requests:      %d\n", result.Total)
	fmt.Fprintf(output, "completed requests:  %d\n", result.Completed)
	fmt.Fprintf(output, "accepted requests:   %d\n", result.Accepted())
	fmt.Fprintf(output, "acceptance rate:     %.2f%%\n", result.AcceptanceRate()*100)
	fmt.Fprintf(output, "transport errors:    %d\n", result.TransportErrors)
	fmt.Fprintf(output, "duration:            %s\n", result.Duration.Round(time.Millisecond))
	fmt.Fprintf(output, "achieved rps:        %.2f\n", result.AchievedRPS)
	fmt.Fprintf(output, "accepted rps:        %.2f\n", result.AcceptedRPS())
	fmt.Fprintf(output, "latency avg:         %s\n", result.Latency.Average.Round(time.Microsecond))
	fmt.Fprintf(output, "latency min:         %s\n", result.Latency.Min.Round(time.Microsecond))
	fmt.Fprintf(output, "latency p50:         %s\n", result.Latency.P50.Round(time.Microsecond))
	fmt.Fprintf(output, "latency p95:         %s\n", result.Latency.P95.Round(time.Microsecond))
	fmt.Fprintf(output, "latency p99:         %s\n", result.Latency.P99.Round(time.Microsecond))
	fmt.Fprintf(output, "latency max:         %s\n", result.Latency.Max.Round(time.Microsecond))
	fmt.Fprintln(output, "status counts:")

	for _, status := range result.OrderedStatuses() {
		fmt.Fprintf(output, "  %d -> %d\n", status, result.StatusCounts[status])
	}
}
