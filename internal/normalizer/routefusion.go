package normalizer

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"
)

type Routefusion struct{}

type routefusionPayload struct {
	Event              string    `json:"event"`
	Status             string    `json:"status"`
	State              string    `json:"state"`
	TransferID         string    `json:"transfer_id"`
	EntityID           string    `json:"entity_id"`
	IncomingTransferID string    `json:"incoming_transfer_id"`
	ID                 string    `json:"id"`
	UUID               string    `json:"uuid"`
	DeliveredAt        time.Time `json:"delivered_at"`
	TransactionDate    time.Time `json:"transaction_date"`
	UpdatedAt          time.Time `json:"updated_at"`
	UpdatedDate        time.Time `json:"updated_date"`
	CreatedAt          time.Time `json:"created_at"`
	CreatedDate        time.Time `json:"created_date"`
}

func NewRoutefusion() Routefusion {
	return Routefusion{}
}

func (Routefusion) ExtractID(_ http.Header, body []byte) (string, error) {
	payload, err := decodeRoutefusionPayload(body)
	if err != nil {
		return "", fmt.Errorf("decode routefusion event: %w", err)
	}

	eventID := payload.eventID()
	if eventID == "" {
		return "", ErrMissingEventID
	}

	return eventID, nil
}

func (Routefusion) Normalize(_ http.Header, body []byte) (WebhookEvent, error) {
	payload, err := decodeRoutefusionPayload(body)
	if err != nil {
		return WebhookEvent{}, fmt.Errorf("decode routefusion event: %w", err)
	}

	eventID := payload.eventID()
	if eventID == "" {
		return WebhookEvent{}, ErrMissingEventID
	}

	eventType := payload.eventType()
	if eventType == "" {
		return WebhookEvent{}, ErrMissingEventType
	}

	return WebhookEvent{
		ID:         eventID,
		Provider:   "routefusion",
		EventType:  eventType,
		OccurredAt: payload.occurredAt(),
		RawPayload: json.RawMessage(body),
	}, nil
}

func decodeRoutefusionPayload(body []byte) (routefusionPayload, error) {
	var payload routefusionPayload
	if err := json.Unmarshal(body, &payload); err != nil {
		return routefusionPayload{}, err
	}

	return payload, nil
}

func (p routefusionPayload) eventID() string {
	for _, candidate := range []string{p.TransferID, p.IncomingTransferID, p.EntityID, p.ID, p.UUID} {
		if candidate = strings.TrimSpace(candidate); candidate != "" {
			return candidate
		}
	}

	return ""
}

func (p routefusionPayload) eventType() string {
	if eventType := strings.TrimSpace(p.Event); eventType != "" {
		return eventType
	}

	if status := strings.TrimSpace(p.Status); status != "" {
		return "status." + status
	}

	if state := strings.TrimSpace(p.State); state != "" {
		return "state." + state
	}

	return ""
}

func (p routefusionPayload) occurredAt() time.Time {
	for _, candidate := range []time.Time{p.DeliveredAt, p.TransactionDate, p.UpdatedAt, p.UpdatedDate, p.CreatedAt, p.CreatedDate} {
		if !candidate.IsZero() {
			return candidate.UTC()
		}
	}

	return time.Now().UTC()
}
