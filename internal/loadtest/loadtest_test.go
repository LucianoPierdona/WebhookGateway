package loadtest

import (
	"testing"
	"time"

	"webhook-gateway/internal/verifier"
)

func TestStripeBuilderProducesVerifiableRequest(t *testing.T) {
	t.Parallel()

	builder := newRequestBuilder(Config{
		Provider: ProviderStripe,
		BaseURL:  "http://localhost:8080",
		Secret:   "whsec_test",
		Mode:     ModeUnique,
	})

	request := builder.build(1)
	if err := verifier.NewStripe("whsec_test", time.Hour).Verify(request.headers, request.body); err != nil {
		t.Fatalf("Verify() error = %v", err)
	}
}

func TestRoutefusionBuilderProducesVerifiableRequest(t *testing.T) {
	t.Parallel()

	builder := newRequestBuilder(Config{
		Provider: ProviderRoutefusion,
		BaseURL:  "http://localhost:8080",
		Secret:   "routefusion_secret",
		Mode:     ModeUnique,
	})

	request := builder.build(1)
	if err := verifier.NewRoutefusion("routefusion_secret").Verify(request.headers, request.body); err != nil {
		t.Fatalf("Verify() error = %v", err)
	}
}

func TestDuplicateModeReusesSameEventID(t *testing.T) {
	t.Parallel()

	builder := newRequestBuilder(Config{
		Provider: ProviderStripe,
		BaseURL:  "http://localhost:8080",
		Secret:   "whsec_test",
		Mode:     ModeDuplicate,
	})

	first := builder.eventID("evt", 1)
	second := builder.eventID("evt", 200)

	if first != second {
		t.Fatalf("duplicate mode ids differ: %q != %q", first, second)
	}
}
