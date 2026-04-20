#!/usr/bin/env sh
set -eu

provider="${1:-stripe}"
base_url="${BASE_URL:-http://localhost:8080}"

hash_hmac_sha256() {
  secret="$1"
  openssl dgst -sha256 -hmac "$secret" | awk '{print $NF}'
}

send_stripe() {
  secret="${STRIPE_WEBHOOK_SECRET:-whsec_test_yoursecrethere}"
  event_id="${EVENT_ID:-evt_demo_123}"
  timestamp="$(date +%s)"
  body="{\"id\":\"${event_id}\",\"type\":\"payment_intent.succeeded\",\"created\":${timestamp},\"data\":{\"object\":{\"id\":\"pi_demo_123\"}}}"
  signature="$(printf '%s' "${timestamp}.${body}" | hash_hmac_sha256 "$secret")"

  curl -sS -X POST "${base_url}/webhooks/stripe" \
    -H "Content-Type: application/json" \
    -H "Stripe-Signature: t=${timestamp},v1=${signature}" \
    -d "${body}"
  printf '\n'
}

send_routefusion() {
  secret="${ROUTEFUSION_WEBHOOK_SECRET:-your_routefusion_secret_here}"
  transfer_id="${TRANSFER_ID:-tr_demo_123}"
  timestamp="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  body="{\"event\":\"transfer.completed\",\"transfer_id\":\"${transfer_id}\",\"status\":\"delivered\",\"source_amount\":5000.00,\"source_currency\":\"USD\",\"destination_amount\":25420.50,\"destination_currency\":\"BRL\",\"exchange_rate\":5.0841,\"fee\":4.50,\"rail\":\"PIX\",\"delivered_at\":\"${timestamp}\",\"reference\":\"INV-demo-123\"}"
  signature="$(printf '%s' "${body}" | hash_hmac_sha256 "$secret")"

  curl -sS -X POST "${base_url}/webhooks/routefusion" \
    -H "Content-Type: application/json" \
    -H "X-Signature: sha256=${signature}" \
    -d "${body}"
  printf '\n'
}

case "$provider" in
  stripe)
    send_stripe
    ;;
  routefusion)
    send_routefusion
    ;;
  *)
    printf 'usage: %s [stripe|routefusion]\n' "$0" >&2
    exit 1
    ;;
esac
