package retry_test

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/mrsobakin/itmo-avito-go/internal/infra/retry"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

var (
	errTransient = errors.New("transient")
	errPermanent = errors.New("permanent")
)

func classify(err error) retry.Decision {
	return retry.Decision{Retry: errors.Is(err, errTransient)}
}

func backoff(jitter float64) retry.Backoff {
	return retry.Backoff{Initial: 100 * time.Millisecond, Max: 2 * time.Second, Multiplier: 2, Jitter: jitter}
}

func TestDelayFollowsFormula(t *testing.T) {
	b := backoff(0)

	got := make([]time.Duration, 0, 7)
	for attempt := range 7 {
		got = append(got, b.Delay(attempt))
	}

	assert.Equal(t, []time.Duration{
		100 * time.Millisecond,
		200 * time.Millisecond,
		400 * time.Millisecond,
		800 * time.Millisecond,
		1600 * time.Millisecond,
		2 * time.Second,
		2 * time.Second,
	}, got)
}

func TestDelayJitterStaysInRange(t *testing.T) {
	b := backoff(0.2)
	seen := map[time.Duration]bool{}

	for range 1000 {
		delay := b.Delay(2)
		seen[delay] = true

		assert.GreaterOrEqual(t, delay, 320*time.Millisecond)
		assert.LessOrEqual(t, delay, 480*time.Millisecond)
	}

	assert.Greater(t, len(seen), 1)
}

func TestDelayJitterAtCapIsNotClipped(t *testing.T) {
	b := backoff(0.25)
	atMax := 0

	for range 1000 {
		delay := b.Delay(10)

		assert.GreaterOrEqual(t, delay, 1200*time.Millisecond)
		assert.LessOrEqual(t, delay, 2*time.Second)

		if delay == 2*time.Second {
			atMax++
		}
	}

	assert.Less(t, atMax, 10)
}

func TestDoRetriesWithBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()

		var calls []time.Duration
		var retries []int

		r := retry.Retrier{
			Backoff:     backoff(0),
			MaxAttempts: 4,
			Classify:    classify,
			OnRetry: func(_ context.Context, err error, attempt int, _ time.Duration) {
				assert.ErrorIs(t, err, errTransient)
				retries = append(retries, attempt)
			},
		}

		err := r.Do(t.Context(), func(context.Context) error {
			calls = append(calls, time.Since(start))
			if len(calls) < 4 {
				return errTransient
			}

			return nil
		})

		require.NoError(t, err)
		assert.Equal(t, []time.Duration{0, 100 * time.Millisecond, 300 * time.Millisecond, 700 * time.Millisecond}, calls)
		assert.Equal(t, []int{1, 2, 3}, retries)
	})
}

func TestDoStopsAfterMaxAttempts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		calls := 0
		r := retry.Retrier{Backoff: backoff(0.2), MaxAttempts: 3, Classify: classify}

		err := r.Do(t.Context(), func(context.Context) error {
			calls++
			return errTransient
		})

		require.ErrorIs(t, err, errTransient)
		assert.Equal(t, 3, calls)
	})
}

func TestDoDoesNotRetryPermanentError(t *testing.T) {
	calls := 0
	r := retry.Retrier{Backoff: backoff(0.2), MaxAttempts: 3, Classify: classify}

	err := r.Do(t.Context(), func(context.Context) error {
		calls++
		return errPermanent
	})

	require.ErrorIs(t, err, errPermanent)
	assert.Equal(t, 1, calls)
}

func TestDoUsesDelayFromDecision(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		var calls []time.Duration

		r := retry.Retrier{
			Backoff:     backoff(0.2),
			MaxAttempts: 2,
			Classify: func(error) retry.Decision {
				return retry.Decision{Retry: true, After: 3 * time.Second}
			},
		}

		_ = r.Do(t.Context(), func(context.Context) error {
			calls = append(calls, time.Since(start))
			return errTransient
		})

		require.Len(t, calls, 2)
		assert.GreaterOrEqual(t, calls[1], 3*time.Second)
		assert.LessOrEqual(t, calls[1], 3600*time.Millisecond)
	})
}

func TestDoCancelInterruptsWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		start := time.Now()
		calls := 0

		r := retry.Retrier{
			Backoff:     retry.Backoff{Initial: time.Hour, Max: time.Hour, Multiplier: 2},
			MaxAttempts: 3,
			Classify:    classify,
		}

		go func() {
			time.Sleep(time.Second)
			cancel()
		}()

		err := r.Do(ctx, func(context.Context) error {
			calls++
			return errTransient
		})

		require.ErrorIs(t, err, errTransient)
		assert.Equal(t, 1, calls)
		assert.Equal(t, time.Second, time.Since(start))
	})
}

func TestDoGivesUpWhenDelayExceedsDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 250*time.Millisecond)
		defer cancel()

		start := time.Now()
		calls := 0

		r := retry.Retrier{Backoff: backoff(0), MaxAttempts: 10, Classify: classify}

		err := r.Do(ctx, func(context.Context) error {
			calls++
			return errTransient
		})

		require.ErrorIs(t, err, errTransient)
		assert.Equal(t, 2, calls)
		assert.Equal(t, 100*time.Millisecond, time.Since(start))
	})
}

func TestSleepRespectsContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()

		start := time.Now()

		require.ErrorIs(t, retry.Sleep(ctx, time.Hour), context.DeadlineExceeded)
		assert.Equal(t, time.Second, time.Since(start))
		require.NoError(t, retry.Sleep(t.Context(), time.Minute))
	})
}
