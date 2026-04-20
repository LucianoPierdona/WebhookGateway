package verifier

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"
)

type Stripe struct {
	secret    []byte
	tolerance time.Duration
}

func NewStripe(secret string, tolerance time.Duration) Stripe {
	return Stripe{
		secret:    []byte(secret),
		tolerance: tolerance,
	}
}

func (v Stripe) Verify(header http.Header, body []byte) error {
	signatureHeader := strings.TrimSpace(header.Get("Stripe-Signature"))
	if signatureHeader == "" {
		return fmt.Errorf("%w: missing Stripe-Signature header", ErrInvalidSignature)
	}

	timestamp, signatures, err := parseStripeSignature(signatureHeader)
	if err != nil {
		return err
	}

	if v.tolerance > 0 {
		signedAt := time.Unix(timestamp, 0).UTC()
		drift := time.Since(signedAt)
		if drift < 0 {
			drift = -drift
		}
		if drift > v.tolerance {
			return fmt.Errorf("%w: timestamp outside tolerance", ErrInvalidSignature)
		}
	}

	mac := hmac.New(sha256.New, v.secret)
	mac.Write([]byte(strconv.FormatInt(timestamp, 10)))
	mac.Write([]byte("."))
	mac.Write(body)
	expected := mac.Sum(nil)

	for _, signature := range signatures {
		decoded, err := hex.DecodeString(signature)
		if err != nil {
			continue
		}
		if hmac.Equal(expected, decoded) {
			return nil
		}
	}

	return ErrInvalidSignature
}

func parseStripeSignature(headerValue string) (int64, []string, error) {
	var (
		timestamp  int64
		signatures []string
		hasTime    bool
	)

	for _, part := range strings.Split(headerValue, ",") {
		key, value, ok := strings.Cut(strings.TrimSpace(part), "=")
		if !ok {
			continue
		}

		switch key {
		case "t":
			parsedTimestamp, err := strconv.ParseInt(value, 10, 64)
			if err != nil {
				return 0, nil, fmt.Errorf("%w: invalid stripe timestamp", ErrInvalidSignature)
			}
			timestamp = parsedTimestamp
			hasTime = true
		case "v1":
			signatures = append(signatures, value)
		}
	}

	if !hasTime || len(signatures) == 0 {
		return 0, nil, fmt.Errorf("%w: missing stripe timestamp or signature", ErrInvalidSignature)
	}

	return timestamp, signatures, nil
}
