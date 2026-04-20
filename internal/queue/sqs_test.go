package queue

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"go.uber.org/zap"

	"webhook-gateway/internal/normalizer"
)

type fakeSQSClient struct {
	mu       sync.Mutex
	calls    []*sqs.SendMessageBatchInput
	output   *sqs.SendMessageBatchOutput
	err      error
	blockFor time.Duration
}

func (f *fakeSQSClient) SendMessageBatch(_ context.Context, input *sqs.SendMessageBatchInput, _ ...func(*sqs.Options)) (*sqs.SendMessageBatchOutput, error) {
	if f.blockFor > 0 {
		time.Sleep(f.blockFor)
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	copiedEntries := make([]sqstypes.SendMessageBatchRequestEntry, len(input.Entries))
	copy(copiedEntries, input.Entries)

	f.calls = append(f.calls, &sqs.SendMessageBatchInput{
		QueueUrl: input.QueueUrl,
		Entries:  copiedEntries,
	})

	if f.err != nil {
		return nil, f.err
	}
	if f.output != nil {
		return f.output, nil
	}

	return &sqs.SendMessageBatchOutput{}, nil
}

func TestSQSPublisherFlushesAtBatchSize(t *testing.T) {
	t.Parallel()

	client := &fakeSQSClient{}
	publisher := newSQSPublisherWithClient(zap.NewNop(), client, SQSConfig{
		Region:        "us-east-1",
		QueueURL:      "https://example.com/queue/webhook-events",
		BufferSize:    8,
		BatchSize:     2,
		FlushInterval: time.Second,
		Workers:       1,
	})
	defer func() {
		_ = publisher.Close(context.Background())
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	errCh := make(chan error, 2)
	go func() { errCh <- publisher.Publish(ctx, sampleEvent("evt_1")) }()
	go func() { errCh <- publisher.Publish(ctx, sampleEvent("evt_2")) }()

	for i := 0; i < 2; i++ {
		if err := <-errCh; err != nil {
			t.Fatalf("Publish() error = %v", err)
		}
	}

	client.mu.Lock()
	defer client.mu.Unlock()

	if len(client.calls) != 1 {
		t.Fatalf("SendMessageBatch calls = %d, want %d", len(client.calls), 1)
	}
	if len(client.calls[0].Entries) != 2 {
		t.Fatalf("batch size = %d, want %d", len(client.calls[0].Entries), 2)
	}
}

func TestSQSPublisherFlushesOnInterval(t *testing.T) {
	t.Parallel()

	client := &fakeSQSClient{}
	publisher := newSQSPublisherWithClient(zap.NewNop(), client, SQSConfig{
		Region:        "us-east-1",
		QueueURL:      "https://example.com/queue/webhook-events",
		BufferSize:    8,
		BatchSize:     10,
		FlushInterval: 20 * time.Millisecond,
		Workers:       1,
	})
	defer func() {
		_ = publisher.Close(context.Background())
	}()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	if err := publisher.Publish(ctx, sampleEvent("evt_interval")); err != nil {
		t.Fatalf("Publish() error = %v", err)
	}

	client.mu.Lock()
	defer client.mu.Unlock()

	if len(client.calls) != 1 {
		t.Fatalf("SendMessageBatch calls = %d, want %d", len(client.calls), 1)
	}
	if len(client.calls[0].Entries) != 1 {
		t.Fatalf("batch size = %d, want %d", len(client.calls[0].Entries), 1)
	}
}

func TestSQSPublisherReturnsEntryFailure(t *testing.T) {
	t.Parallel()

	client := &fakeSQSClient{
		output: &sqs.SendMessageBatchOutput{
			Failed: []sqstypes.BatchResultErrorEntry{
				{
					Id:      aws.String("0"),
					Message: aws.String("simulated SQS failure"),
				},
			},
		},
	}
	publisher := newSQSPublisherWithClient(zap.NewNop(), client, SQSConfig{
		Region:        "us-east-1",
		QueueURL:      "https://example.com/queue/webhook-events",
		BufferSize:    8,
		BatchSize:     1,
		FlushInterval: time.Second,
		Workers:       1,
	})
	defer func() {
		_ = publisher.Close(context.Background())
	}()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	err := publisher.Publish(ctx, sampleEvent("evt_failed"))
	if err == nil {
		t.Fatal("Publish() error = nil, want non-nil")
	}
	if err.Error() != "simulated SQS failure" {
		t.Fatalf("Publish() error = %q, want %q", err.Error(), "simulated SQS failure")
	}
}

func TestSQSPublisherReturnsTransportError(t *testing.T) {
	t.Parallel()

	client := &fakeSQSClient{err: errors.New("transport down")}
	publisher := newSQSPublisherWithClient(zap.NewNop(), client, SQSConfig{
		Region:        "us-east-1",
		QueueURL:      "https://example.com/queue/webhook-events",
		BufferSize:    8,
		BatchSize:     1,
		FlushInterval: time.Second,
		Workers:       1,
	})
	defer func() {
		_ = publisher.Close(context.Background())
	}()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	err := publisher.Publish(ctx, sampleEvent("evt_transport"))
	if err == nil {
		t.Fatal("Publish() error = nil, want non-nil")
	}
}

func TestSQSPublisherCloseRejectsNewPublishes(t *testing.T) {
	t.Parallel()

	client := &fakeSQSClient{}
	publisher := newSQSPublisherWithClient(zap.NewNop(), client, SQSConfig{
		Region:        "us-east-1",
		QueueURL:      "https://example.com/queue/webhook-events",
		BufferSize:    8,
		BatchSize:     1,
		FlushInterval: time.Second,
		Workers:       1,
	})

	if err := publisher.Close(context.Background()); err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	err := publisher.Publish(context.Background(), sampleEvent("evt_closed"))
	if !errors.Is(err, ErrPublisherClosed) {
		t.Fatalf("Publish() error = %v, want %v", err, ErrPublisherClosed)
	}
}

func sampleEvent(id string) normalizer.WebhookEvent {
	return normalizer.WebhookEvent{
		ID:         id,
		Provider:   "stripe",
		EventType:  "payment_intent.succeeded",
		OccurredAt: time.Unix(1710000000, 0).UTC(),
		RawPayload: []byte(`{"id":"` + id + `"}`),
	}
}
