package verifier

import (
	"errors"
	"net/http"
)

var ErrInvalidSignature = errors.New("invalid signature")

type Verifier interface {
	Verify(header http.Header, body []byte) error
}
