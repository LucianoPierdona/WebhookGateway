package pipeline

import (
	"context"
	"fmt"
	"sync"

	"go.uber.org/zap"

	"webhook-gateway/internal/idempotency"
	"webhook-gateway/internal/ingress"
	"webhook-gateway/internal/normalizer"
	"webhook-gateway/internal/queue"
	"webhook-gateway/internal/telemetry"
)

type Processor struct {
	logger      *zap.Logger
	input       *ingress.MemoryQueue
	store       idempotency.Store
	publisher   queue.Publisher
	normalizers map[string]normalizer.Provider
	workerCtx   context.Context
	cancel      context.CancelFunc
	wg          sync.WaitGroup
}

func NewProcessor(
	logger *zap.Logger,
	input *ingress.MemoryQueue,
	store idempotency.Store,
	publisher queue.Publisher,
) *Processor {
	workerCtx, cancel := context.WithCancel(context.Background())

	return &Processor{
		logger:    logger,
		input:     input,
		store:     store,
		publisher: publisher,
		workerCtx: workerCtx,
		cancel:    cancel,
		normalizers: map[string]normalizer.Provider{
			"stripe":      normalizer.NewStripe(),
			"routefusion": normalizer.NewRoutefusion(),
		},
	}
}

func (p *Processor) Start(workers int) {
	if workers < 1 {
		workers = 1
	}

	for i := 0; i < workers; i++ {
		workerID := i + 1
		p.wg.Add(1)
		go p.runWorker(workerID)
	}
}

func (p *Processor) runWorker(workerID int) {
	defer p.wg.Done()

	logger := p.logger.With(zap.Int("processor_worker", workerID))

	for envelope := range p.input.Channel() {
		if err := p.processEnvelope(p.workerCtx, envelope); err != nil {
			telemetry.AddProcessorFailure(envelope.Provider)
			logger.Error(
				"process envelope",
				zap.String("provider", envelope.Provider),
				zap.String("request_id", envelope.RequestID),
				zap.Error(err),
			)
		}
	}
}

func (p *Processor) processEnvelope(ctx context.Context, envelope ingress.Envelope) error {
	normalizerForProvider, ok := p.normalizers[envelope.Provider]
	if !ok {
		return fmt.Errorf("unsupported provider %q", envelope.Provider)
	}

	eventID, err := normalizerForProvider.ExtractID(envelope.Header, envelope.Body)
	if err != nil {
		return fmt.Errorf("extract event id: %w", err)
	}

	inserted, err := p.store.Record(ctx, envelope.Provider, eventID)
	if err != nil {
		return fmt.Errorf("record idempotency key: %w", err)
	}
	if !inserted {
		return nil
	}

	event, err := normalizerForProvider.Normalize(envelope.Header, envelope.Body)
	if err != nil {
		return fmt.Errorf("normalize event: %w", err)
	}
	event.ID = eventID
	event.RequestID = envelope.RequestID

	if err := p.publisher.Publish(ctx, event); err != nil {
		return fmt.Errorf("publish normalized event: %w", err)
	}

	return nil
}

func (p *Processor) Wait(ctx context.Context) error {
	done := make(chan struct{})
	go func() {
		p.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		p.cancel()
		<-done
		return ctx.Err()
	}
}
