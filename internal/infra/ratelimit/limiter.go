package ratelimit

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

const (
	resultAllowed  = "allowed"
	resultDelayed  = "delayed"
	resultRejected = "rejected"
)

var ErrLimited = errors.New("rate limit exceeded")

type Limiter struct {
	rate      float64
	burst     float64
	decisions metric.Int64Counter

	mu     sync.Mutex
	tokens float64
	last   time.Time
}

func New(rps float64, burst int, meter metric.Meter) (*Limiter, error) {
	decisions, err := meter.Int64Counter("tripgo.ratelimit.decisions",
		metric.WithUnit("{decision}"), metric.WithDescription("Outcome of acquiring a rate limiter token."))
	if err != nil {
		return nil, fmt.Errorf("create rate limiter decisions counter: %w", err)
	}

	return &Limiter{
		rate:      rps,
		burst:     float64(burst),
		decisions: decisions,
		tokens:    float64(burst),
		last:      time.Now(),
	}, nil
}

func (l *Limiter) Wait(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		l.count(ctx, resultRejected)
		return fmt.Errorf("%w: %w", ErrLimited, err)
	}

	delay, ok := l.reserve(ctx)
	if !ok {
		l.count(ctx, resultRejected)
		return ErrLimited
	}

	if delay == 0 {
		l.count(ctx, resultAllowed)
		return nil
	}

	timer := time.NewTimer(delay)
	defer timer.Stop()

	select {
	case <-timer.C:
		l.count(ctx, resultDelayed)
		return nil
	case <-ctx.Done():
		l.release()
		l.count(ctx, resultRejected)

		return fmt.Errorf("%w: %w", ErrLimited, ctx.Err())
	}
}

func (l *Limiter) reserve(ctx context.Context) (time.Duration, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()

	now := time.Now()
	l.refill(now)

	delay := time.Duration(max(0, 1-l.tokens) / l.rate * float64(time.Second))
	if deadline, ok := ctx.Deadline(); ok && now.Add(delay).After(deadline) {
		return 0, false
	}

	l.tokens--

	return delay, true
}

func (l *Limiter) release() {
	l.mu.Lock()
	defer l.mu.Unlock()

	l.refill(time.Now())
	l.tokens = min(l.burst, l.tokens+1)
}

func (l *Limiter) refill(now time.Time) {
	l.tokens = min(l.burst, l.tokens+now.Sub(l.last).Seconds()*l.rate)
	l.last = now
}

func (l *Limiter) count(ctx context.Context, result string) {
	l.decisions.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
}
