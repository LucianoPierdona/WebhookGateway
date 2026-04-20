package normalizer_test

import (
	"net/http"
	"testing"
	"time"

	"webhook-gateway/internal/normalizer"
)

func TestStripeNormalize(t *testing.T) {
	t.Parallel()

	body := []byte(`{"id":"evt_123","type":"payment_intent.succeeded","created":1710000000,"data":{}}`)
	event, err := normalizer.NewStripe().Normalize(http.Header{}, body)
	if err != nil {
		t.Fatalf("Normalize() error = %v", err)
	}

	if event.ID != "evt_123" {
		t.Fatalf("event.ID = %q, want %q", event.ID, "evt_123")
	}
	if event.Provider != "stripe" {
		t.Fatalf("event.Provider = %q, want %q", event.Provider, "stripe")
	}
	if event.EventType != "payment_intent.succeeded" {
		t.Fatalf("event.EventType = %q, want %q", event.EventType, "payment_intent.succeeded")
	}
	expectedTime := time.Unix(1710000000, 0).UTC()
	if !event.OccurredAt.Equal(expectedTime) {
		t.Fatalf("event.OccurredAt = %s, want %s", event.OccurredAt, expectedTime)
	}
}

func TestRoutefusionNormalize(t *testing.T) {
	t.Parallel()

	body := []byte(`{"event":"transfer.completed","transfer_id":"tr_123","status":"delivered","delivered_at":"2024-10-10T10:00:00Z"}`)
	event, err := normalizer.NewRoutefusion().Normalize(http.Header{}, body)
	if err != nil {
		t.Fatalf("Normalize() error = %v", err)
	}

	if event.ID != "tr_123" {
		t.Fatalf("event.ID = %q, want %q", event.ID, "tr_123")
	}
	if event.Provider != "routefusion" {
		t.Fatalf("event.Provider = %q, want %q", event.Provider, "routefusion")
	}
	if event.EventType != "transfer.completed" {
		t.Fatalf("event.EventType = %q, want %q", event.EventType, "transfer.completed")
	}
	expectedTime := time.Date(2024, 10, 10, 10, 0, 0, 0, time.UTC)
	if !event.OccurredAt.Equal(expectedTime) {
		t.Fatalf("event.OccurredAt = %s, want %s", event.OccurredAt, expectedTime)
	}
}

func TestRoutefusionNormalizeFallsBackToStateAndUUID(t *testing.T) {
	t.Parallel()

	body := []byte(`{"uuid":"incoming_123","state":"verified","updated_date":"2024-11-11T11:00:00Z"}`)
	event, err := normalizer.NewRoutefusion().Normalize(http.Header{}, body)
	if err != nil {
		t.Fatalf("Normalize() error = %v", err)
	}

	if event.ID != "incoming_123" {
		t.Fatalf("event.ID = %q, want %q", event.ID, "incoming_123")
	}
	if event.EventType != "state.verified" {
		t.Fatalf("event.EventType = %q, want %q", event.EventType, "state.verified")
	}
	expectedTime := time.Date(2024, 11, 11, 11, 0, 0, 0, time.UTC)
	if !event.OccurredAt.Equal(expectedTime) {
		t.Fatalf("event.OccurredAt = %s, want %s", event.OccurredAt, expectedTime)
	}
}
