package queue

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"go.uber.org/zap"

	"webhook-gateway/internal/normalizer"
	"webhook-gateway/internal/telemetry"
)

const (
	MaxSQSBatchSize    = 10
	maxSQSMessageBytes = 256 * 1024
)

var ErrPublisherClosed = errors.New("queue publisher is closed")

type SQSConfig struct {
	Region        string
	EndpointURL   string
	QueueURL      string
	BufferSize    int
	BatchSize     int
	FlushInterval time.Duration
	Workers       int
}

type sendMessageBatchAPI interface {
	SendMessageBatch(ctx context.Context, params *sqs.SendMessageBatchInput, optFns ...func(*sqs.Options)) (*sqs.SendMessageBatchOutput, error)
}

type SQSPublisher struct {
	logger        *zap.Logger
	client        sendMessageBatchAPI
	queueURL      string
	batchSize     int
	flushInterval time.Duration
	fifo          bool
	input         chan publishRequest
	workerCtx     context.Context
	cancel        context.CancelFunc

	mu     sync.RWMutex
	closed bool
	wg     sync.WaitGroup
}

type publishRequest struct {
	event  normalizer.WebhookEvent
	result chan error
}

type batchEntry struct {
	id      string
	request publishRequest
	entry   sqstypes.SendMessageBatchRequestEntry
}

func NewSQSPublisher(ctx context.Context, logger *zap.Logger, cfg SQSConfig) (*SQSPublisher, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}

	awsCfg, err := awsconfig.LoadDefaultConfig(ctx, awsconfig.WithRegion(cfg.Region))
	if err != nil {
		return nil, fmt.Errorf("load AWS config: %w", err)
	}

	client := sqs.NewFromConfig(awsCfg, func(options *sqs.Options) {
		if cfg.EndpointURL != "" {
			options.BaseEndpoint = aws.String(cfg.EndpointURL)
		}
	})

	return newSQSPublisherWithClient(logger, client, cfg), nil
}

func newSQSPublisherWithClient(logger *zap.Logger, client sendMessageBatchAPI, cfg SQSConfig) *SQSPublisher {
	workerCtx, cancel := context.WithCancel(context.Background())

	publisher := &SQSPublisher{
		logger:        logger.With(zap.String("queue_backend", "sqs"), zap.String("sqs_queue_url", cfg.QueueURL)),
		client:        client,
		queueURL:      cfg.QueueURL,
		batchSize:     cfg.BatchSize,
		flushInterval: cfg.FlushInterval,
		fifo:          strings.HasSuffix(cfg.QueueURL, ".fifo"),
		input:         make(chan publishRequest, cfg.BufferSize),
		workerCtx:     workerCtx,
		cancel:        cancel,
	}

	for i := 0; i < cfg.Workers; i++ {
		publisher.wg.Add(1)
		go publisher.runWorker(i + 1)
	}

	return publisher
}

func (p *SQSPublisher) Publish(ctx context.Context, event normalizer.WebhookEvent) error {
	request := publishRequest{
		event:  event,
		result: make(chan error, 1),
	}

	p.mu.RLock()
	if p.closed {
		p.mu.RUnlock()
		return ErrPublisherClosed
	}

	select {
	case <-ctx.Done():
		p.mu.RUnlock()
		return ctx.Err()
	case p.input <- request:
		p.mu.RUnlock()
	}

	select {
	case <-ctx.Done():
		return ctx.Err()
	case err := <-request.result:
		return err
	}
}

func (p *SQSPublisher) Close(ctx context.Context) error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	close(p.input)
	p.mu.Unlock()

	done := make(chan struct{})
	go func() {
		p.wg.Wait()
		close(done)
	}()

	select {
	case <-ctx.Done():
		p.cancel()
		return ctx.Err()
	case <-done:
		return nil
	}
}

func (p *SQSPublisher) runWorker(workerID int) {
	defer p.wg.Done()

	logger := p.logger.With(zap.Int("sqs_worker", workerID))
	timer := time.NewTimer(p.flushInterval)
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}

	var (
		batch       []publishRequest
		timerActive bool
	)

	stopTimer := func() {
		if !timerActive {
			return
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timerActive = false
	}

	startTimer := func() {
		if timerActive {
			return
		}
		timer.Reset(p.flushInterval)
		timerActive = true
	}

	flush := func() {
		if len(batch) == 0 {
			stopTimer()
			return
		}

		if err := p.sendBatch(p.workerCtx, batch); err != nil {
			logger.Error("send SQS batch", zap.Int("batch_size", len(batch)), zap.Error(err))
		} else {
			logger.Debug("sent SQS batch", zap.Int("batch_size", len(batch)))
		}

		batch = batch[:0]
		stopTimer()
	}

	for {
		select {
		case request, ok := <-p.input:
			if !ok {
				flush()
				return
			}

			batch = append(batch, request)
			startTimer()

			if len(batch) >= p.batchSize {
				flush()
			}
		case <-timer.C:
			timerActive = false
			flush()
		}
	}
}

func (p *SQSPublisher) sendBatch(ctx context.Context, requests []publishRequest) error {
	entries, immediateErrs := p.buildBatchEntries(requests)
	for _, immediateErr := range immediateErrs {
		immediateErr.request.result <- immediateErr.err
	}

	if len(entries) == 0 {
		return nil
	}

	sqsEntries := make([]sqstypes.SendMessageBatchRequestEntry, 0, len(entries))
	for _, entry := range entries {
		sqsEntries = append(sqsEntries, entry.entry)
	}

	output, err := p.client.SendMessageBatch(ctx, &sqs.SendMessageBatchInput{
		Entries:  sqsEntries,
		QueueUrl: aws.String(p.queueURL),
	})
	if err != nil {
		telemetry.AddPublisherFailure("sqs")
		for _, entry := range entries {
			entry.request.result <- fmt.Errorf("send message batch: %w", err)
		}
		return err
	}

	failedByID := make(map[string]string, len(output.Failed))
	for _, failed := range output.Failed {
		id := aws.ToString(failed.Id)
		message := strings.TrimSpace(aws.ToString(failed.Message))
		if message == "" {
			message = "SQS batch entry failed"
		}
		failedByID[id] = message
	}

	for _, entry := range entries {
		if message, failed := failedByID[entry.id]; failed {
			entry.request.result <- errors.New(message)
			continue
		}

		entry.request.result <- nil
	}

	if len(output.Failed) > 0 {
		telemetry.AddPublisherFailure("sqs")
		return fmt.Errorf("%d SQS batch entries failed", len(output.Failed))
	}

	return nil
}

func (p *SQSPublisher) buildBatchEntries(requests []publishRequest) ([]batchEntry, []publishFailure) {
	entries := make([]batchEntry, 0, len(requests))
	failures := make([]publishFailure, 0)

	for i, request := range requests {
		body, err := json.Marshal(request.event)
		if err != nil {
			failures = append(failures, publishFailure{
				request: request,
				err:     fmt.Errorf("marshal webhook event: %w", err),
			})
			continue
		}
		if len(body) > maxSQSMessageBytes {
			failures = append(failures, publishFailure{
				request: request,
				err:     fmt.Errorf("SQS message exceeds %d bytes", maxSQSMessageBytes),
			})
			continue
		}

		entryID := strconv.Itoa(i)
		entry := sqstypes.SendMessageBatchRequestEntry{
			Id:          aws.String(entryID),
			MessageBody: aws.String(string(body)),
			MessageAttributes: map[string]sqstypes.MessageAttributeValue{
				"provider": {
					DataType:    aws.String("String"),
					StringValue: aws.String(request.event.Provider),
				},
				"event_type": {
					DataType:    aws.String("String"),
					StringValue: aws.String(request.event.EventType),
				},
				"event_id": {
					DataType:    aws.String("String"),
					StringValue: aws.String(request.event.ID),
				},
			},
		}
		if request.event.RequestID != "" {
			entry.MessageAttributes["request_id"] = sqstypes.MessageAttributeValue{
				DataType:    aws.String("String"),
				StringValue: aws.String(request.event.RequestID),
			}
		}

		if p.fifo {
			entry.MessageGroupId = aws.String(request.event.Provider)
			entry.MessageDeduplicationId = aws.String(request.event.Provider + ":" + request.event.ID)
		}

		entries = append(entries, batchEntry{
			id:      entryID,
			request: request,
			entry:   entry,
		})
	}

	return entries, failures
}

type publishFailure struct {
	request publishRequest
	err     error
}

func (c SQSConfig) validate() error {
	if strings.TrimSpace(c.Region) == "" {
		return errors.New("AWS region is required for SQS publisher")
	}
	if strings.TrimSpace(c.QueueURL) == "" {
		return errors.New("SQS queue URL is required for SQS publisher")
	}
	if c.BufferSize <= 0 {
		return errors.New("SQS buffer size must be greater than 0")
	}
	if c.BatchSize <= 0 || c.BatchSize > MaxSQSBatchSize {
		return fmt.Errorf("SQS batch size must be between 1 and %d", MaxSQSBatchSize)
	}
	if c.FlushInterval <= 0 {
		return errors.New("SQS flush interval must be greater than 0")
	}
	if c.Workers <= 0 {
		return errors.New("SQS worker count must be greater than 0")
	}

	return nil
}
