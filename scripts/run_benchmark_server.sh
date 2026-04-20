#!/usr/bin/env sh
set -eu

benchmark_profile_path=".env.benchmark"

if [ -f .env ]; then
  set -a
  . ./.env
  set +a
fi

if [ -f "$benchmark_profile_path" ]; then
  set -a
  . "./$benchmark_profile_path"
  set +a
fi

case "${DATABASE_URL:-}" in
  *localhost*|*127.0.0.1*)
    case "$DATABASE_URL" in
      *sslmode=*)
        ;;
      *\?*)
        export DATABASE_URL="${DATABASE_URL}&sslmode=disable&sslrootcert="
        printf 'benchmark profile: appended sslmode=disable&sslrootcert= to local DATABASE_URL\n'
        ;;
      *)
        export DATABASE_URL="${DATABASE_URL}?sslmode=disable&sslrootcert="
        printf 'benchmark profile: appended sslmode=disable&sslrootcert= to local DATABASE_URL\n'
        ;;
    esac
    ;;
esac

benchmark_var_is_set() {
  var_name="$1"
  [ -f "$benchmark_profile_path" ] && grep -q "^${var_name}=" "$benchmark_profile_path"
}

cpus="$(getconf _NPROCESSORS_ONLN 2>/dev/null || echo 8)"

if benchmark_var_is_set GOMAXPROCS; then
  gomaxprocs="$GOMAXPROCS"
else
  gomaxprocs="$cpus"
fi

if benchmark_var_is_set PROCESSOR_WORKERS; then
  worker_count="$PROCESSOR_WORKERS"
else
  worker_count="$((cpus * 6))"
fi

if benchmark_var_is_set PG_MIN_CONNS; then
  pg_min_conns="$PG_MIN_CONNS"
else
  pg_min_conns="$cpus"
fi

if benchmark_var_is_set PG_MAX_CONNS; then
  pg_max_conns="$PG_MAX_CONNS"
else
  pg_max_conns="$worker_count"
fi

export GOMAXPROCS="$gomaxprocs"
export QUEUE_BACKEND="${QUEUE_BACKEND:-memory}"
export LOG_HTTP_REQUESTS="${LOG_HTTP_REQUESTS:-false}"
export LOG_CONSUMED_EVENTS="${LOG_CONSUMED_EVENTS:-false}"
export INGRESS_ENQUEUE_TIMEOUT="${INGRESS_ENQUEUE_TIMEOUT:-75ms}"
export INGRESS_QUEUE_CAPACITY="${INGRESS_QUEUE_CAPACITY:-262144}"
export QUEUE_CAPACITY="${QUEUE_CAPACITY:-262144}"
export CONSUMER_WORKERS="${CONSUMER_WORKERS:-1}"
export PROCESSOR_WORKERS="$worker_count"
export PG_MIN_CONNS="$pg_min_conns"
export PG_MAX_CONNS="$pg_max_conns"

printf 'benchmark profile\n'
printf '  GOMAXPROCS=%s\n' "$GOMAXPROCS"
printf '  QUEUE_BACKEND=%s\n' "$QUEUE_BACKEND"
printf '  PROCESSOR_WORKERS=%s\n' "$PROCESSOR_WORKERS"
printf '  PG_MIN_CONNS=%s\n' "$PG_MIN_CONNS"
printf '  PG_MAX_CONNS=%s\n' "$PG_MAX_CONNS"
printf '  INGRESS_QUEUE_CAPACITY=%s\n' "$INGRESS_QUEUE_CAPACITY"
printf '  QUEUE_CAPACITY=%s\n' "$QUEUE_CAPACITY"
printf '  INGRESS_ENQUEUE_TIMEOUT=%s\n' "$INGRESS_ENQUEUE_TIMEOUT"

exec go run ./cmd/server
