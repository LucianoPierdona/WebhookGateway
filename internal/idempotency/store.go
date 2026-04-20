package idempotency

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

const insertIdempotencyKeySQL = `
INSERT INTO idempotency_keys (key, provider)
VALUES ($1, $2)
ON CONFLICT DO NOTHING
`

const deleteExpiredKeysSQL = `
DELETE FROM idempotency_keys
WHERE received_at < $1
`

type Store interface {
	Record(ctx context.Context, provider, eventID string) (bool, error)
}

type PostgresStore struct {
	pool *pgxpool.Pool
}

func NewPostgresStore(pool *pgxpool.Pool) *PostgresStore {
	return &PostgresStore{pool: pool}
}

func (s *PostgresStore) Record(ctx context.Context, provider, eventID string) (bool, error) {
	key := fmt.Sprintf("%s:%s", provider, eventID)

	commandTag, err := s.pool.Exec(ctx, insertIdempotencyKeySQL, key, provider)
	if err != nil {
		return false, fmt.Errorf("insert idempotency key: %w", err)
	}

	return commandTag.RowsAffected() == 1, nil
}

func (s *PostgresStore) DeleteOlderThan(ctx context.Context, before time.Time) (int64, error) {
	commandTag, err := s.pool.Exec(ctx, deleteExpiredKeysSQL, before)
	if err != nil {
		return 0, fmt.Errorf("delete expired idempotency keys: %w", err)
	}

	return commandTag.RowsAffected(), nil
}
