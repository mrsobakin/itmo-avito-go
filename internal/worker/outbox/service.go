package outbox

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/mrsobakin/itmo-avito-go/internal/infra/kafka"
	"github.com/mrsobakin/itmo-avito-go/internal/infra/retry"
	"github.com/mrsobakin/itmo-avito-go/internal/model"
)

type Options struct {
	PollInterval time.Duration
	BatchSize    uint64
	Topic        string
	Backoff      retry.Backoff
}

type Deps struct {
	Events   eventRepository
	Tx       txManager
	Producer producer
	Meter    metric.Meter
	Tracer   trace.Tracer
	Logger   *slog.Logger
}

type Service struct {
	opts    Options
	deps    Deps
	metrics *metrics

	stopLoop   context.CancelFunc
	cancelWork context.CancelFunc
	done       chan struct{}
}

func New(opts Options, deps Deps) (*Service, error) {
	m, err := newMetrics(deps.Meter)
	if err != nil {
		return nil, err
	}

	return &Service{opts: opts, deps: deps, metrics: m}, nil
}

func (s *Service) Start(ctx context.Context) {
	workCtx, cancelWork := context.WithCancel(ctx)
	loopCtx, stopLoop := context.WithCancel(workCtx)
	s.stopLoop, s.cancelWork = stopLoop, cancelWork
	s.done = make(chan struct{})

	go s.run(loopCtx, workCtx)

	s.deps.Logger.InfoContext(ctx, "outbox publisher started",
		"poll_interval", s.opts.PollInterval.String(), "batch_size", s.opts.BatchSize)
}

func (s *Service) Stop(ctx context.Context) error {
	s.stopLoop()
	defer s.cancelWork()

	select {
	case <-s.done:
		s.deps.Logger.InfoContext(ctx, "outbox publisher stopped")
		return nil
	case <-ctx.Done():
		return fmt.Errorf("stop outbox publisher: %w", ctx.Err())
	}
}

func (s *Service) run(loopCtx, workCtx context.Context) {
	defer close(s.done)

	ticker := time.NewTicker(s.opts.PollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-loopCtx.Done():
			return
		case <-ticker.C:
		}

		if loopCtx.Err() != nil {
			return
		}

		for {
			full, failed, err := s.publishBatch(workCtx)
			if err != nil || failed > 0 || !full || loopCtx.Err() != nil {
				break
			}
		}

		s.refreshStats(workCtx)
	}
}

func (s *Service) publishBatch(ctx context.Context) (full bool, failed int, err error) {
	ctx, span := s.deps.Tracer.Start(ctx, "outbox.publish")
	defer span.End()

	err = s.deps.Tx.Do(ctx, func(ctx context.Context) error {
		events, err := s.deps.Events.ClaimPending(ctx, s.opts.BatchSize)
		if err != nil {
			return err
		}

		full, failed = uint64(len(events)) == s.opts.BatchSize, 0
		if len(events) == 0 {
			return nil
		}

		errs := s.publish(ctx, events)
		for _, err := range errs {
			if err != nil {
				failed++
			}
		}

		s.metrics.record(ctx, len(events)-failed, failed)
		published := make([]uuid.UUID, 0, len(events))

		for i, event := range events {
			if errs[i] == nil {
				published = append(published, event.ID)
				continue
			}

			retryIn := s.opts.Backoff.Delay(event.Attempts)
			s.deps.Logger.WarnContext(ctx, "outbox event publish failed",
				"event_id", event.ID, "event_type", event.EventType, "attempt", event.Attempts+1,
				"retry_in", retryIn.String(), "error", errs[i])

			if err := s.deps.Events.MarkFailed(ctx, event.ID, errs[i].Error(), retryIn); err != nil {
				return err
			}
		}

		if len(published) == 0 {
			return nil
		}

		return s.deps.Events.MarkPublished(ctx, published)
	})
	if err != nil {
		if ctx.Err() == nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, "publish outbox batch")
			s.deps.Logger.ErrorContext(ctx, "outbox batch failed", "error", err)
		}

		return false, 0, fmt.Errorf("publish outbox batch: %w", err)
	}

	return full, failed, nil
}

func (s *Service) publish(ctx context.Context, events []model.OutboxEvent) []error {
	errs := make([]error, len(events))

	var wg sync.WaitGroup
	for i, event := range events {
		wg.Go(func() { errs[i] = s.publishOne(ctx, event) })
	}

	wg.Wait()

	return errs
}

func (s *Service) publishOne(ctx context.Context, event model.OutboxEvent) error {
	ctx = propagation.TraceContext{}.Extract(ctx, propagation.MapCarrier(event.Headers))

	headers := make([]kafka.Header, 0, len(event.Headers))
	for _, key := range slices.Sorted(maps.Keys(event.Headers)) {
		headers = append(headers, kafka.Header{Key: key, Value: []byte(event.Headers[key])})
	}

	return s.deps.Producer.Publish(ctx, kafka.Message{
		Topic:   s.opts.Topic,
		Key:     []byte(event.AggregateID.String()),
		Value:   event.Payload,
		Headers: headers,
	})
}

func (s *Service) refreshStats(ctx context.Context) {
	stats, err := s.deps.Events.Stats(ctx)
	if err != nil {
		if ctx.Err() == nil {
			s.deps.Logger.WarnContext(ctx, "outbox stats refresh failed", "error", err)
		}

		return
	}

	s.metrics.pending.Store(stats.Pending)

	var oldest int64
	if stats.Oldest != nil {
		oldest = stats.Oldest.UnixNano()
	}

	s.metrics.oldest.Store(oldest)
}
