package loadtest

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	ProviderStripe      = "stripe"
	ProviderRoutefusion = "routefusion"
	ModeUnique          = "unique"
	ModeDuplicate       = "duplicate"
)

type Config struct {
	Provider    string
	BaseURL     string
	Secret      string
	Total       int
	Concurrency int
	Timeout     time.Duration
	Mode        string
}

type Result struct {
	Provider        string
	Mode            string
	TargetURL       string
	Total           int
	Completed       int
	TransportErrors int
	StatusCounts    map[int]int
	Duration        time.Duration
	AchievedRPS     float64
	Latency         LatencySummary
}

type LatencySummary struct {
	Min     time.Duration
	Average time.Duration
	P50     time.Duration
	P95     time.Duration
	P99     time.Duration
	Max     time.Duration
}

type outcome struct {
	statusCode int
	latency    time.Duration
	err        error
}

type signedRequest struct {
	url     string
	headers http.Header
	body    []byte
}

func Run(ctx context.Context, cfg Config) (Result, error) {
	if err := cfg.validate(); err != nil {
		return Result{}, err
	}

	client := &http.Client{
		Timeout: cfg.Timeout,
		Transport: &http.Transport{
			Proxy:               http.ProxyFromEnvironment,
			MaxIdleConns:        cfg.Concurrency * 4,
			MaxIdleConnsPerHost: cfg.Concurrency * 4,
			MaxConnsPerHost:     cfg.Concurrency * 4,
			IdleConnTimeout:     90 * time.Second,
			DisableCompression:  true,
		},
	}
	defer client.CloseIdleConnections()

	builder := newRequestBuilder(cfg)

	jobs := make(chan int, cfg.Concurrency*2)
	results := make(chan outcome, cfg.Concurrency*2)

	var workers sync.WaitGroup
	for i := 0; i < cfg.Concurrency; i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for index := range jobs {
				reqData := builder.build(index)
				request, err := http.NewRequestWithContext(ctx, http.MethodPost, reqData.url, bytes.NewReader(reqData.body))
				if err != nil {
					results <- outcome{err: fmt.Errorf("build request: %w", err)}
					continue
				}
				request.Header = reqData.headers

				startedAt := time.Now()
				response, err := client.Do(request)
				latency := time.Since(startedAt)
				if err != nil {
					results <- outcome{latency: latency, err: err}
					continue
				}

				_, _ = io.Copy(io.Discard, response.Body)
				_ = response.Body.Close()

				results <- outcome{
					statusCode: response.StatusCode,
					latency:    latency,
				}
			}
		}()
	}

	startedAt := time.Now()
	go func() {
		defer close(jobs)
		for i := 0; i < cfg.Total; i++ {
			select {
			case <-ctx.Done():
				return
			case jobs <- i:
			}
		}
	}()

	go func() {
		workers.Wait()
		close(results)
	}()

	aggregate := aggregator{
		statusCounts: make(map[int]int),
		latencies:    make([]time.Duration, 0, cfg.Total),
	}

	for result := range results {
		aggregate.record(result)
	}

	duration := time.Since(startedAt)
	completed := aggregate.completed()
	achievedRPS := 0.0
	if duration > 0 {
		achievedRPS = float64(completed) / duration.Seconds()
	}

	return Result{
		Provider:        cfg.Provider,
		Mode:            cfg.Mode,
		TargetURL:       builder.targetURL,
		Total:           cfg.Total,
		Completed:       completed,
		TransportErrors: aggregate.transportErrors,
		StatusCounts:    aggregate.statusCounts,
		Duration:        duration,
		AchievedRPS:     achievedRPS,
		Latency:         aggregate.summary(),
	}, nil
}

func (r Result) OrderedStatuses() []int {
	statuses := make([]int, 0, len(r.StatusCounts))
	for status := range r.StatusCounts {
		statuses = append(statuses, status)
	}
	sort.Ints(statuses)
	return statuses
}

func (r Result) Accepted() int {
	return r.StatusCounts[http.StatusAccepted]
}

func (r Result) AcceptanceRate() float64 {
	if r.Total == 0 {
		return 0
	}

	return float64(r.Accepted()) / float64(r.Total)
}

func (r Result) AcceptedRPS() float64 {
	if r.Duration <= 0 {
		return 0
	}

	return float64(r.Accepted()) / r.Duration.Seconds()
}

func (c Config) validate() error {
	if c.Provider != ProviderStripe && c.Provider != ProviderRoutefusion {
		return fmt.Errorf("unsupported provider %q", c.Provider)
	}
	if strings.TrimSpace(c.BaseURL) == "" {
		return fmt.Errorf("base URL is required")
	}
	if strings.TrimSpace(c.Secret) == "" {
		return fmt.Errorf("secret is required")
	}
	if c.Total <= 0 {
		return fmt.Errorf("total must be greater than 0")
	}
	if c.Concurrency <= 0 {
		return fmt.Errorf("concurrency must be greater than 0")
	}
	if c.Timeout <= 0 {
		return fmt.Errorf("timeout must be greater than 0")
	}
	if c.Mode != ModeUnique && c.Mode != ModeDuplicate {
		return fmt.Errorf("unsupported mode %q", c.Mode)
	}

	return nil
}

type requestBuilder struct {
	provider  string
	baseURL   string
	secret    []byte
	mode      string
	targetURL string
	runID     string
}

func newRequestBuilder(cfg Config) requestBuilder {
	targetURL := strings.TrimRight(cfg.BaseURL, "/") + "/webhooks/" + cfg.Provider
	return requestBuilder{
		provider:  cfg.Provider,
		baseURL:   cfg.BaseURL,
		secret:    []byte(cfg.Secret),
		mode:      cfg.Mode,
		targetURL: targetURL,
		runID:     strconv.FormatInt(time.Now().UnixNano(), 36),
	}
}

func (b requestBuilder) build(index int) signedRequest {
	switch b.provider {
	case ProviderRoutefusion:
		return b.buildRoutefusion(index)
	default:
		return b.buildStripe(index)
	}
}

func (b requestBuilder) buildStripe(index int) signedRequest {
	now := time.Now().UTC()
	eventID := b.eventID("evt", index)
	paymentIntentID := b.eventID("pi", index)
	body := []byte(fmt.Sprintf(
		`{"id":"%s","type":"payment_intent.succeeded","created":%d,"data":{"object":{"id":"%s"}}}`,
		eventID,
		now.Unix(),
		paymentIntentID,
	))

	mac := hmac.New(sha256.New, b.secret)
	timestamp := strconv.FormatInt(now.Unix(), 10)
	mac.Write([]byte(timestamp))
	mac.Write([]byte("."))
	mac.Write(body)
	signature := hex.EncodeToString(mac.Sum(nil))

	headers := http.Header{}
	headers.Set("Content-Type", "application/json")
	headers.Set("Stripe-Signature", fmt.Sprintf("t=%s,v1=%s", timestamp, signature))

	return signedRequest{
		url:     b.targetURL,
		headers: headers,
		body:    body,
	}
}

func (b requestBuilder) buildRoutefusion(index int) signedRequest {
	now := time.Now().UTC()
	transferID := b.eventID("tr", index)
	body := []byte(fmt.Sprintf(
		`{"event":"transfer.completed","transfer_id":"%s","status":"delivered","source_amount":5000.00,"source_currency":"USD","destination_amount":25420.50,"destination_currency":"BRL","exchange_rate":5.0841,"fee":4.50,"rail":"PIX","delivered_at":"%s","reference":"INV-%d"}`,
		transferID,
		now.Format(time.RFC3339),
		index,
	))

	mac := hmac.New(sha256.New, b.secret)
	mac.Write(body)
	signature := hex.EncodeToString(mac.Sum(nil))

	headers := http.Header{}
	headers.Set("Content-Type", "application/json")
	headers.Set("X-Signature", "sha256="+signature)

	return signedRequest{
		url:     b.targetURL,
		headers: headers,
		body:    body,
	}
}

func (b requestBuilder) eventID(prefix string, index int) string {
	if b.mode == ModeDuplicate {
		return fmt.Sprintf("%s_%s_dup", prefix, b.runID)
	}

	return fmt.Sprintf("%s_%s_%d", prefix, b.runID, index)
}

type aggregator struct {
	transportErrors int
	statusCounts    map[int]int
	latencies       []time.Duration
	totalLatency    time.Duration
	minLatency      time.Duration
	maxLatency      time.Duration
}

func (a *aggregator) record(result outcome) {
	if result.err != nil {
		a.transportErrors++
		return
	}

	a.statusCounts[result.statusCode]++
	if len(a.latencies) == 0 || result.latency < a.minLatency {
		a.minLatency = result.latency
	}
	if result.latency > a.maxLatency {
		a.maxLatency = result.latency
	}
	a.totalLatency += result.latency
	a.latencies = append(a.latencies, result.latency)
}

func (a *aggregator) completed() int {
	total := 0
	for _, count := range a.statusCounts {
		total += count
	}

	return total
}

func (a *aggregator) summary() LatencySummary {
	if len(a.latencies) == 0 {
		return LatencySummary{}
	}

	sort.Slice(a.latencies, func(i, j int) bool {
		return a.latencies[i] < a.latencies[j]
	})

	return LatencySummary{
		Min:     a.minLatency,
		Average: a.totalLatency / time.Duration(len(a.latencies)),
		P50:     percentile(a.latencies, 0.50),
		P95:     percentile(a.latencies, 0.95),
		P99:     percentile(a.latencies, 0.99),
		Max:     a.maxLatency,
	}
}

func percentile(values []time.Duration, target float64) time.Duration {
	if len(values) == 0 {
		return 0
	}

	index := int(float64(len(values)-1) * target)
	if index < 0 {
		index = 0
	}
	if index >= len(values) {
		index = len(values) - 1
	}

	return values[index]
}
