package normalizer

import (
	"encoding/json"
	"errors"
	"net/http"
	"time"
)

var (
	ErrMissingEventID   = errors.New("missing event id")
	ErrMissingEventType = errors.New("missing event type")
)

type WebhookEvent struct {
	ID         string          `json:"id"`
	RequestID  string          `json:"request_id,omitempty"`
	Provider   string          `json:"provider"`
	EventType  string          `json:"event_type"`
	OccurredAt time.Time       `json:"occurred_at"`
	RawPayload json.RawMessage `json:"raw_payload"`
}

type Provider interface {
	ExtractID(header http.Header, body []byte) (string, error)
	Normalize(header http.Header, body []byte) (WebhookEvent, error)
}
