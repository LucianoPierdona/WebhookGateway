package queue

import (
	"context"
	"errors"
	"sync"

	"webhook-gateway/internal/normalizer"
)

var ErrMemoryQueueClosed = errors.New("memory event queue is closed")

type Publisher interface {
	Publish(ctx context.Context, event normalizer.WebhookEvent) error
}

type MemoryQueue struct {
	mu     sync.RWMutex
	closed bool
	ch     chan normalizer.WebhookEvent
}

func NewMemoryQueue(capacity int) *MemoryQueue {
	if capacity < 1 {
		capacity = 1
	}

	return &MemoryQueue{
		ch: make(chan normalizer.WebhookEvent, capacity),
	}
}

func (q *MemoryQueue) Publish(ctx context.Context, event normalizer.WebhookEvent) error {
	q.mu.RLock()
	if q.closed {
		q.mu.RUnlock()
		return ErrMemoryQueueClosed
	}

	select {
	case <-ctx.Done():
		q.mu.RUnlock()
		return ctx.Err()
	case q.ch <- event:
		q.mu.RUnlock()
		return nil
	}
}

func (q *MemoryQueue) Channel() <-chan normalizer.WebhookEvent {
	return q.ch
}

func (q *MemoryQueue) Close() error {
	q.mu.Lock()
	defer q.mu.Unlock()

	if q.closed {
		return nil
	}

	q.closed = true
	close(q.ch)
	return nil
}

func (q *MemoryQueue) Len() int {
	return len(q.ch)
}
