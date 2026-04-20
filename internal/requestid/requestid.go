package requestid

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"net/http"
	"strconv"
	"strings"
	"time"
)

type contextKey string

const (
	headerName = "X-Request-ID"
	key        = contextKey("request_id")
)

func New() string {
	buf := make([]byte, 16)
	if _, err := rand.Read(buf); err != nil {
		return "req_" + strconv.FormatInt(time.Now().UnixNano(), 36)
	}

	return hex.EncodeToString(buf)
}

func FromHeader(header http.Header) string {
	return strings.TrimSpace(header.Get(headerName))
}

func WithContext(ctx context.Context, requestID string) context.Context {
	return context.WithValue(ctx, key, requestID)
}

func FromContext(ctx context.Context) string {
	value, _ := ctx.Value(key).(string)
	return value
}
