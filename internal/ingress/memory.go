package ingress

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"time"
)

var ErrQueueClosed = errors.New("ingress queue is closed")

type Envelope struct {
	Provider   string
	Header     http.Header
	Body       []byte
	ReceivedAt time.Time
	RequestID  string
}

type Publisher interface {
	Publish(ctx context.Context, envelope Envelope) error
}

type MemoryQueue struct {
	mu     sync.RWMutex
	closed bool
	ch     chan Envelope
}

func NewMemoryQueue(capacity int) *MemoryQueue {
	if capacity < 1 {
		capacity = 1
	}

	return &MemoryQueue{
		ch: make(chan Envelope, capacity),
	}
}

func (q *MemoryQueue) Publish(ctx context.Context, envelope Envelope) error {
	q.mu.RLock()
	if q.closed {
		q.mu.RUnlock()
		return ErrQueueClosed
	}

	select {
	case <-ctx.Done():
		q.mu.RUnlock()
		return ctx.Err()
	case q.ch <- envelope:
		q.mu.RUnlock()
		return nil
	}
}

func (q *MemoryQueue) Channel() <-chan Envelope {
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
