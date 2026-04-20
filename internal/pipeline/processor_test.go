package pipeline

import (
	"context"
	"net/http"
	"testing"
	"time"

	"go.uber.org/zap"

	"webhook-gateway/internal/ingress"
	"webhook-gateway/internal/normalizer"
)

type stubStore struct {
	inserted bool
	err      error
}

func (s stubStore) Record(context.Context, string, string) (bool, error) {
	return s.inserted, s.err
}

type stubPublisher struct {
	published bool
	err       error
}

func (s *stubPublisher) Publish(_ context.Context, _ normalizer.WebhookEvent) error {
	s.published = true
	return s.err
}

func TestProcessorPublishesUniqueEnvelope(t *testing.T) {
	t.Parallel()

	publisher := &stubPublisher{}
	processor := NewProcessor(
		zap.NewNop(),
		ingress.NewMemoryQueue(1),
		stubStore{inserted: true},
		publisher,
	)

	envelope := ingress.Envelope{
		Provider: "stripe",
		Header:   http.Header{},
		Body:     []byte(`{"id":"evt_123","type":"payment_intent.succeeded","created":1710000000,"data":{}}`),
	}

	if err := processor.processEnvelope(context.Background(), envelope); err != nil {
		t.Fatalf("processEnvelope() error = %v", err)
	}
	if !publisher.published {
		t.Fatal("publisher.Publish() was not called, want true")
	}
}

func TestProcessorSkipsDuplicateEnvelope(t *testing.T) {
	t.Parallel()

	publisher := &stubPublisher{}
	processor := NewProcessor(
		zap.NewNop(),
		ingress.NewMemoryQueue(1),
		stubStore{inserted: false},
		publisher,
	)

	envelope := ingress.Envelope{
		Provider:   "routefusion",
		Header:     http.Header{},
		Body:       []byte(`{"event":"transfer.completed","transfer_id":"tr_123","delivered_at":"2024-10-10T10:00:00Z"}`),
		ReceivedAt: time.Now().UTC(),
	}

	if err := processor.processEnvelope(context.Background(), envelope); err != nil {
		t.Fatalf("processEnvelope() error = %v", err)
	}
	if publisher.published {
		t.Fatal("publisher.Publish() was called, want false")
	}
}
