package telemetry

import (
	"expvar"
	"strconv"
	"sync"
)

var (
	httpRequests          = expvar.NewMap("http_requests_total")
	signatureFailures     = expvar.NewMap("signature_failures_total")
	ingressPublishErrors  = expvar.NewMap("ingress_publish_errors_total")
	processorFailures     = expvar.NewMap("processor_failures_total")
	publisherFailures     = expvar.NewMap("publisher_failures_total")
	queueDepthPublishOnce sync.Once
)

func AddHTTPRequest(status int) {
	httpRequests.Add(strconv.Itoa(status), 1)
}

func AddSignatureFailure(provider string) {
	signatureFailures.Add(provider, 1)
}

func AddIngressPublishError(reason string) {
	ingressPublishErrors.Add(reason, 1)
}

func AddProcessorFailure(provider string) {
	processorFailures.Add(provider, 1)
}

func AddPublisherFailure(backend string) {
	publisherFailures.Add(backend, 1)
}

func PublishQueueDepths(ingressDepthFn func() int, eventDepthFn func() int) {
	queueDepthPublishOnce.Do(func() {
		if ingressDepthFn != nil {
			expvar.Publish("ingress_queue_depth", expvar.Func(func() any {
				return ingressDepthFn()
			}))
		}
		if eventDepthFn != nil {
			expvar.Publish("event_queue_depth", expvar.Func(func() any {
				return eventDepthFn()
			}))
		}
	})
}
