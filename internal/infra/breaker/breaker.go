package breaker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

type State int

const (
	Closed State = iota
	Open
	HalfOpen
)

func (s State) String() string {
	switch s {
	case Closed:
		return "closed"
	case Open:
		return "open"
	default:
		return "half_open"
	}
}

type Outcome int

const (
	Success Outcome = iota
	Failure
	Ignored
)

var ErrOpen = errors.New("circuit breaker is open")

type Options struct {
	FailureThreshold int
	OpenTimeout      time.Duration
	SuccessThreshold int
}

type Breaker struct {
	opts        Options
	logger      *slog.Logger
	transitions metric.Int64Counter

	mu         sync.Mutex
	state      State
	generation uint64
	failures   int
	successes  int
	probes     int
	openedAt   time.Time
}

func New(opts Options, meter metric.Meter, logger *slog.Logger) (*Breaker, error) {
	b := &Breaker{opts: opts, logger: logger}

	var err error

	b.transitions, err = meter.Int64Counter("tripgo.circuit_breaker.transitions",
		metric.WithUnit("{transition}"), metric.WithDescription("Circuit breaker state transitions."))
	if err != nil {
		return nil, fmt.Errorf("create circuit breaker transitions counter: %w", err)
	}

	_, err = meter.Int64ObservableGauge("tripgo.circuit_breaker.state",
		metric.WithUnit("{state}"),
		metric.WithDescription("Circuit breaker state: 0 closed, 1 open, 2 half-open."),
		metric.WithInt64Callback(func(ctx context.Context, o metric.Int64Observer) error {
			o.Observe(int64(b.State(ctx)))
			return nil
		}))
	if err != nil {
		return nil, fmt.Errorf("create circuit breaker state gauge: %w", err)
	}

	return b, nil
}

func (b *Breaker) State(ctx context.Context) State {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.expireOpen(ctx)

	return b.state
}

func (b *Breaker) Allow(ctx context.Context) (func(Outcome), error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.expireOpen(ctx)

	switch b.state {
	case Open:
		return nil, ErrOpen
	case HalfOpen:
		if b.probes+b.successes >= b.opts.SuccessThreshold {
			return nil, ErrOpen
		}

		b.probes++
	}

	generation := b.generation

	return func(outcome Outcome) { b.done(ctx, generation, outcome) }, nil
}

func (b *Breaker) done(ctx context.Context, generation uint64, outcome Outcome) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if generation != b.generation {
		return
	}

	if b.state == HalfOpen {
		b.probes--
	}

	switch outcome {
	case Success:
		b.succeed(ctx)
	case Failure:
		b.fail(ctx)
	case Ignored:
	}
}

func (b *Breaker) succeed(ctx context.Context) {
	switch b.state {
	case Closed:
		b.failures = 0
	case HalfOpen:
		b.successes++
		if b.successes >= b.opts.SuccessThreshold {
			b.transition(ctx, Closed)
		}
	case Open:
	}
}

func (b *Breaker) fail(ctx context.Context) {
	switch b.state {
	case Closed:
		b.failures++
		if b.failures >= b.opts.FailureThreshold {
			b.transition(ctx, Open)
		}
	case HalfOpen:
		b.transition(ctx, Open)
	case Open:
	}
}

func (b *Breaker) expireOpen(ctx context.Context) {
	if b.state == Open && time.Since(b.openedAt) >= b.opts.OpenTimeout {
		b.transition(ctx, HalfOpen)
	}
}

func (b *Breaker) transition(ctx context.Context, to State) {
	from := b.state
	b.state = to
	b.generation++
	b.failures, b.successes, b.probes = 0, 0, 0

	if to == Open {
		b.openedAt = time.Now()
	}

	b.transitions.Add(ctx, 1, metric.WithAttributes(
		attribute.String("from", from.String()),
		attribute.String("to", to.String()),
	))
	b.logger.WarnContext(ctx, "circuit breaker state changed", "from", from.String(), "to", to.String())
}
