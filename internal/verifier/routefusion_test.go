package verifier_test

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"testing"

	"webhook-gateway/internal/verifier"
)

func TestRoutefusionVerify(t *testing.T) {
	t.Parallel()

	secret := "routefusion_secret"
	body := []byte(`{"event":"transfer.completed","transfer_id":"tr_123"}`)

	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(body)
	signature := hex.EncodeToString(mac.Sum(nil))

	headers := http.Header{}
	headers.Set("X-Signature", fmt.Sprintf("sha256=%s", signature))

	if err := verifier.NewRoutefusion(secret).Verify(headers, body); err != nil {
		t.Fatalf("Verify() error = %v", err)
	}
}

func TestRoutefusionVerifyRejectsBadSignature(t *testing.T) {
	t.Parallel()

	headers := http.Header{}
	headers.Set("X-Signature", "sha256=deadbeef")

	if err := verifier.NewRoutefusion("routefusion_secret").Verify(headers, []byte(`{"event":"transfer.completed","transfer_id":"tr_123"}`)); err == nil {
		t.Fatal("Verify() error = nil, want non-nil")
	}
}
