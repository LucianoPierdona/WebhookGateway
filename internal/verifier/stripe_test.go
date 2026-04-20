package verifier_test

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"strconv"
	"testing"
	"time"

	"webhook-gateway/internal/verifier"
)

func TestStripeVerify(t *testing.T) {
	t.Parallel()

	secret := "whsec_test"
	body := []byte(`{"id":"evt_123","type":"payment_intent.succeeded"}`)
	timestamp := time.Now().Unix()
	signature := stripeSignature(secret, timestamp, body)

	headers := http.Header{}
	headers.Set("Stripe-Signature", fmt.Sprintf("t=%d,v1=%s", timestamp, signature))

	if err := verifier.NewStripe(secret, 5*time.Minute).Verify(headers, body); err != nil {
		t.Fatalf("Verify() error = %v", err)
	}
}

func TestStripeVerifyRejectsOldTimestamp(t *testing.T) {
	t.Parallel()

	secret := "whsec_test"
	body := []byte(`{"id":"evt_123","type":"payment_intent.succeeded"}`)
	timestamp := time.Now().Add(-10 * time.Minute).Unix()
	signature := stripeSignature(secret, timestamp, body)

	headers := http.Header{}
	headers.Set("Stripe-Signature", fmt.Sprintf("t=%d,v1=%s", timestamp, signature))

	if err := verifier.NewStripe(secret, 5*time.Minute).Verify(headers, body); err == nil {
		t.Fatal("Verify() error = nil, want non-nil")
	}
}

func stripeSignature(secret string, timestamp int64, body []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(strconv.FormatInt(timestamp, 10)))
	mac.Write([]byte("."))
	mac.Write(body)
	return hex.EncodeToString(mac.Sum(nil))
}
