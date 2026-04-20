package verifier

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"strings"
)

type Routefusion struct {
	secret []byte
}

func NewRoutefusion(secret string) Routefusion {
	return Routefusion{
		secret: []byte(secret),
	}
}

func (v Routefusion) Verify(header http.Header, body []byte) error {
	signatureHeader := strings.TrimSpace(header.Get("X-Signature"))
	signature, ok := strings.CutPrefix(signatureHeader, "sha256=")
	if !ok || signature == "" {
		return fmt.Errorf("%w: missing X-Signature header", ErrInvalidSignature)
	}

	decodedSignature, err := hex.DecodeString(signature)
	if err != nil {
		return fmt.Errorf("%w: invalid routefusion signature encoding", ErrInvalidSignature)
	}

	mac := hmac.New(sha256.New, v.secret)
	mac.Write(body)
	expected := mac.Sum(nil)

	if !hmac.Equal(expected, decodedSignature) {
		return ErrInvalidSignature
	}

	return nil
}
