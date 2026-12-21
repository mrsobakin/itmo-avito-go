package retry

import (
	"context"
	"math"
	"math/rand/v2"
	"time"
)

type Backoff struct {
	Initial    time.Duration
	Max        time.Duration
	Multiplier float64
	Jitter     float64
}

func (b Backoff) Delay(attempt int) time.Duration {
	base := min(float64(b.Initial)*math.Pow(b.Multiplier, float64(attempt)), float64(b.Max)/(1+b.Jitter))

	return time.Duration(base * (1 + b.Jitter*(2*rand.Float64()-1)))
}

func (b Backoff) atLeast(delay time.Duration) time.Duration {
	return delay + time.Duration(float64(delay)*b.Jitter*rand.Float64())
}

type Decision struct {
	Retry bool
	After time.Duration
}

type Retrier struct {
	Backoff     Backoff
	MaxAttempts int
	Classify    func(err error) Decision
	OnRetry     func(ctx context.Context, err error, attempt int, delay time.Duration)
}

func (r Retrier) Do(ctx context.Context, fn func(ctx context.Context) error) error {
	for attempt := 0; ; attempt++ {
		err := fn(ctx)
		if err == nil || attempt+1 >= r.MaxAttempts {
			return err
		}

		decision := r.Classify(err)
		if !decision.Retry {
			return err
		}

		delay := r.Backoff.Delay(attempt)
		if decision.After > 0 {
			delay = r.Backoff.atLeast(decision.After)
		}

		if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) < delay {
			return err
		}

		if r.OnRetry != nil {
			r.OnRetry(ctx, err, attempt+1, delay)
		}

		if Sleep(ctx, delay) != nil {
			return err
		}
	}
}

func Sleep(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
