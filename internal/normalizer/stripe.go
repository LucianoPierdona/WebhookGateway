package normalizer

import (
	"encoding/json"
	"fmt"
	"net/http"
	"time"
)

type Stripe struct{}

func NewStripe() Stripe {
	return Stripe{}
}

func (Stripe) ExtractID(_ http.Header, body []byte) (string, error) {
	var payload struct {
		ID string `json:"id"`
	}

	if err := json.Unmarshal(body, &payload); err != nil {
		return "", fmt.Errorf("decode stripe event id: %w", err)
	}
	if payload.ID == "" {
		return "", ErrMissingEventID
	}

	return payload.ID, nil
}

func (Stripe) Normalize(_ http.Header, body []byte) (WebhookEvent, error) {
	var payload struct {
		ID      string `json:"id"`
		Type    string `json:"type"`
		Created int64  `json:"created"`
	}

	if err := json.Unmarshal(body, &payload); err != nil {
		return WebhookEvent{}, fmt.Errorf("decode stripe event: %w", err)
	}
	if payload.ID == "" {
		return WebhookEvent{}, ErrMissingEventID
	}
	if payload.Type == "" {
		return WebhookEvent{}, ErrMissingEventType
	}

	occurredAt := time.Now().UTC()
	if payload.Created > 0 {
		occurredAt = time.Unix(payload.Created, 0).UTC()
	}

	return WebhookEvent{
		ID:         payload.ID,
		Provider:   "stripe",
		EventType:  payload.Type,
		OccurredAt: occurredAt,
		RawPayload: json.RawMessage(body),
	}, nil
}
