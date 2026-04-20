CREATE INDEX IF NOT EXISTS idx_idempotency_keys_received_at
ON idempotency_keys (received_at);
