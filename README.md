# Webhook Gateway

Webhook Gateway is a Go service for receiving signed webhooks, validating them against the raw request body, acknowledging ingress quickly, and processing accepted events asynchronously. It currently supports Stripe and Routefusion providers and can publish normalized events to either an in-memory queue or batched Amazon SQS.

## Overview

- `POST /webhooks/stripe`
- `POST /webhooks/routefusion`
- `GET /health`
- `GET /debug/vars`
- bounded request body reads
- provider-specific HMAC signature verification
- asynchronous ingress and processing pipeline
- PostgreSQL-backed idempotency store
- graceful shutdown that drains accepted work before exit
- configurable downstream publisher: memory queue or batched SQS
- built-in load generator and local benchmark profile
- LocalStack support for local SQS development

## Architecture

```text
client
  |
  v
HTTP server
  |
  +--> request ID middleware
  |
  +--> signature verifier
  |
  +--> ingress queue
           |
           v
      async processor workers
           |
           +--> PostgreSQL idempotency
           |
           +--> payload normalizer
           |
           +--> event publisher
                    |
                    +--> memory queue -> async consumer logs events
                    |
                    +--> batched SQS publisher
```

## Request Lifecycle

1. Read the raw request body with a configured size limit.
2. Verify the provider signature against the raw bytes.
3. Enqueue the verified envelope into the ingress queue with a bounded enqueue timeout.
4. Return `202 Accepted`.
5. Background workers perform idempotency, normalization, and downstream publication.

The synchronous path is intentionally small so database work and downstream publishing do not sit directly on the HTTP critical path.

## Delivery Semantics

### Graceful shutdown

Accepted requests are drained during graceful shutdown:

- the HTTP server stops accepting new requests first
- in-flight handlers are allowed to finish
- the ingress queue is closed after HTTP shutdown begins
- processor workers drain accepted envelopes
- the downstream publisher is flushed or closed after processing completes

This prevents the failure mode where a request receives `202 Accepted` while background workers have already stopped.

### Crash durability

`202 Accepted` does not currently mean the event is durably stored before the response is returned.

Current behavior:

- graceful shutdown is handled safely
- process crashes can still lose accepted work while ingress is in memory
- true pre-ack durability would require a durable ingress stage such as WAL-backed buffering or synchronous durable queueing

### Idempotency behavior

Idempotency is asynchronous.

Implications:

- duplicates still consume ingress capacity and processor work
- duplicate requests are not identified in the HTTP response
- deduplication happens when the processor reaches PostgreSQL

This design trades synchronous duplicate detection for a smaller and faster ingress path.

### Backpressure behavior

If the ingress queue is saturated, the handler will stop waiting after `INGRESS_ENQUEUE_TIMEOUT` and return `503 Service Unavailable` with `{"status":"ingress_backpressure"}`.

That behavior is intentional. It makes overload visible instead of allowing long request hangs or unbounded memory growth.

## Configuration

Copy `.env.example` to `.env` and adjust as needed.

```env
PORT=8080
DATABASE_URL=postgres://webhook:webhook@db:5432/webhook_gateway?sslmode=disable
STRIPE_WEBHOOK_SECRET=whsec_test_yoursecrethere
ROUTEFUSION_WEBHOOK_SECRET=your_routefusion_secret_here
QUEUE_BACKEND=memory
AWS_REGION=us-east-1
AWS_ENDPOINT_URL=
SQS_QUEUE_URL=
SQS_BATCH_SIZE=10
SQS_FLUSH_INTERVAL=250ms
SQS_PUBLISH_WORKERS=8
LOG_HTTP_REQUESTS=false
LOG_CONSUMED_EVENTS=true
REQUEST_BODY_LIMIT_BYTES=1048576
INGRESS_ENQUEUE_TIMEOUT=250ms
INGRESS_QUEUE_CAPACITY=131072
QUEUE_CAPACITY=65536
PROCESSOR_WORKERS=16
CONSUMER_WORKERS=4
IDEMPOTENCY_TTL=168h
IDEMPOTENCY_CLEANUP_INTERVAL=1h
PG_MAX_CONNS=64
PG_MIN_CONNS=4
```

Important knobs:

- `QUEUE_BACKEND=memory|sqs`
- `INGRESS_ENQUEUE_TIMEOUT`
- `INGRESS_QUEUE_CAPACITY`
- `QUEUE_CAPACITY`
- `PROCESSOR_WORKERS`
- `SQS_BATCH_SIZE`
- `SQS_FLUSH_INTERVAL`
- `SQS_PUBLISH_WORKERS`
- `IDEMPOTENCY_TTL`
- `IDEMPOTENCY_CLEANUP_INTERVAL`
- `LOG_HTTP_REQUESTS`
- `LOG_CONSUMED_EVENTS`

Validation enforces `STRIPE_SIGNATURE_TOLERANCE > 0`, so Stripe replay protection cannot be silently disabled by setting it to zero.

## Running Locally

### Docker Compose

```bash
cp .env.example .env
docker compose up --build
```

### Native Go

If you are running the service directly on your machine instead of inside Docker Compose, change the `DATABASE_URL` host from `db` to `localhost`.

```bash
cp .env.example .env
set -a
. ./.env
set +a
go run ./cmd/server
```

### Local SQS With LocalStack

Set these values in `.env` before starting the stack:

```env
QUEUE_BACKEND=sqs
AWS_REGION=us-east-1
AWS_ENDPOINT_URL=http://localstack:4566
SQS_QUEUE_URL=http://localstack:4566/000000000000/webhook-events
LOG_CONSUMED_EVENTS=false
```

## Database Migrations

Migrations are embedded and versioned under `migrations/`.

Current migrations cover:

- idempotency table creation
- `received_at` index for retention cleanup

Retention cleanup runs in-process on a configurable interval using `IDEMPOTENCY_TTL` and `IDEMPOTENCY_CLEANUP_INTERVAL`.

## Endpoints

### Health

```bash
curl http://localhost:8080/health
```

### Stripe test request

```bash
./scripts/send_test_webhook.sh stripe
```

### Routefusion test request

```bash
./scripts/send_test_webhook.sh routefusion
```

Routefusion requests are verified from the raw body using `X-Signature: sha256=<hex>`. The Routefusion normalizer accepts transfer-style payloads and can extract event identifiers from fields such as `transfer_id`, `incoming_transfer_id`, `entity_id`, `id`, or `uuid`.

## Load Testing

For throughput tests that are intended to measure the server rather than logging overhead:

- disable per-event consumer logging
- usually disable HTTP access logging
- use the memory backend for local ceiling tests
- use the SQS backend when you want to exercise the downstream queueing path
- quote accepted RPS, not total RPS, when discussing useful throughput

### Local Benchmark Profile

The repository includes a dedicated benchmark launcher:

```bash
cp .env.benchmark.example .env.benchmark
./scripts/run_benchmark_server.sh
```

The benchmark profile is optimized for local throughput testing:

- memory backend instead of SQS
- HTTP and consumer logging disabled
- larger ingress and event queues for burst absorption
- processor workers and PostgreSQL pool sized from local CPU count unless explicitly overridden
- shorter enqueue timeout so overload becomes fast backpressure instead of long tail latency

If you run the server natively against a Dockerized local PostgreSQL instance, the benchmark profile uses:

```env
DATABASE_URL=postgres://webhook:webhook@localhost:5432/webhook_gateway?sslmode=disable&sslrootcert=
```

This avoids `pgx` inheriting a local `~/.postgresql/root.crt` and incorrectly trying to initialize TLS for the loopback benchmark connection.

Example:

```bash
./scripts/run_benchmark_server.sh
./scripts/load_test.sh -provider routefusion -total 1000000 -concurrency 200
```

The load generator reports both `achieved rps` and `accepted rps`. `Accepted rps` is the more useful metric because it excludes rejected overload responses.

### LocalStack-backed SQS test

```bash
QUEUE_BACKEND=sqs \
AWS_REGION=us-east-1 \
AWS_ENDPOINT_URL=http://localhost:4566 \
SQS_QUEUE_URL=http://localhost:4566/000000000000/webhook-events \
LOG_HTTP_REQUESTS=false \
LOG_CONSUMED_EVENTS=false \
go run ./cmd/server
```

The load generator reports exact latency percentiles based on collected request samples rather than bucket ceilings.

## Observability

Current observability surface:

- request IDs are generated or propagated via `X-Request-ID`
- request IDs are propagated into asynchronous processing logs
- non-2xx HTTP requests are logged even when full request logging is disabled
- SQS messages carry event metadata and request ID as attributes when available
- basic counters and queue depth gauges are exposed on `GET /debug/vars`

Not yet implemented:

- full metrics for queue lag, dedupe rate, and downstream publish latency
- distributed tracing
- durable ingress ahead of `202 Accepted`
- retries and a dead-letter strategy for asynchronous failures

## Testing

```bash
go test ./...
```

Coverage includes:

- signature verifiers
- normalizers
- handler behavior for success, large payloads, bad signatures, and publish failures
- panic recovery middleware
- processor behavior for unique and duplicate events
- SQS batch publisher behavior
