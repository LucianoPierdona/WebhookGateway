package idempotency

import (
	"context"
	"sync"
	"time"

	"go.uber.org/zap"
)

type Cleaner struct {
	logger   *zap.Logger
	store    *PostgresStore
	ttl      time.Duration
	interval time.Duration
	wg       sync.WaitGroup
}

func NewCleaner(logger *zap.Logger, store *PostgresStore, ttl, interval time.Duration) *Cleaner {
	return &Cleaner{
		logger:   logger,
		store:    store,
		ttl:      ttl,
		interval: interval,
	}
}

func (c *Cleaner) Start(ctx context.Context) {
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()

		ticker := time.NewTicker(c.interval)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				deleted, err := c.store.DeleteOlderThan(ctx, time.Now().UTC().Add(-c.ttl))
				if err != nil {
					c.logger.Error("cleanup idempotency keys", zap.Error(err))
					continue
				}
				if deleted > 0 {
					c.logger.Info("cleaned idempotency keys", zap.Int64("rows_deleted", deleted))
				}
			}
		}
	}()
}

func (c *Cleaner) Wait(ctx context.Context) error {
	done := make(chan struct{})
	go func() {
		c.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
