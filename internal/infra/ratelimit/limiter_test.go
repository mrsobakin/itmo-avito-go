package ratelimit_test

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.uber.org/goleak"

	"github.com/mrsobakin/itmo-avito-go/internal/infra/ratelimit"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

const (
	allowed  = "allowed"
	delayed  = "delayed"
	rejected = "rejected"
)

func newLimiter(t *testing.T, rps float64, burst int) (*ratelimit.Limiter, *sdkmetric.ManualReader) {
	t.Helper()

	reader := sdkmetric.NewManualReader()
	limiter, err := ratelimit.New(rps, burst, sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("test"))
	require.NoError(t, err)

	return limiter, reader
}

func decisions(t *testing.T, reader *sdkmetric.ManualReader) map[string]int64 {
	t.Helper()

	var data metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &data))

	result := map[string]int64{}
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name != "tripgo.ratelimit.decisions" {
				continue
			}

			for _, point := range m.Data.(metricdata.Sum[int64]).DataPoints {
				value, _ := point.Attributes.Value("result")
				result[value.AsString()] = point.Value
			}
		}
	}

	return result
}

func TestRateOverOneSecond(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		limiter, reader := newLimiter(t, 10, 1)
		start := time.Now()

		passed := 0
		for {
			require.NoError(t, limiter.Wait(t.Context()))

			if time.Since(start) >= time.Second {
				break
			}

			passed++
		}

		assert.Equal(t, 10, passed)
		assert.Equal(t, map[string]int64{allowed: 1, delayed: 10}, decisions(t, reader))
	})
}

func TestBurst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		limiter, reader := newLimiter(t, 1, 5)
		start := time.Now()

		for range 5 {
			require.NoError(t, limiter.Wait(t.Context()))
		}

		assert.Equal(t, time.Duration(0), time.Since(start))

		require.NoError(t, limiter.Wait(t.Context()))
		assert.Equal(t, time.Second, time.Since(start))
		assert.Equal(t, map[string]int64{allowed: 5, delayed: 1}, decisions(t, reader))
	})
}

func TestTokensRefillUpToBurst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		limiter, _ := newLimiter(t, 10, 3)

		for range 3 {
			require.NoError(t, limiter.Wait(t.Context()))
		}

		time.Sleep(time.Hour)
		start := time.Now()

		for range 3 {
			require.NoError(t, limiter.Wait(t.Context()))
		}

		assert.Equal(t, time.Duration(0), time.Since(start))

		require.NoError(t, limiter.Wait(t.Context()))
		assert.Equal(t, 100*time.Millisecond, time.Since(start))
	})
}

func TestConcurrentWaiters(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		limiter, reader := newLimiter(t, 10, 10)
		start := time.Now()

		var (
			mu      sync.Mutex
			elapsed []time.Duration
			wg      sync.WaitGroup
		)

		for range 100 {
			wg.Go(func() {
				assert.NoError(t, limiter.Wait(t.Context()))

				mu.Lock()
				elapsed = append(elapsed, time.Since(start))
				mu.Unlock()
			})
		}

		wg.Wait()

		assert.Len(t, elapsed, 100)
		assert.Equal(t, 9*time.Second, time.Since(start))
		assert.Equal(t, map[string]int64{allowed: 10, delayed: 90}, decisions(t, reader))

		perSecond := map[time.Duration]int{}
		for _, e := range elapsed {
			perSecond[e.Truncate(time.Second)]++
		}

		for second, count := range perSecond {
			assert.LessOrEqual(t, count, 20, second)
		}
	})
}

func TestRejectsWhenTokenDoesNotFitDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		limiter, reader := newLimiter(t, 1, 1)
		require.NoError(t, limiter.Wait(t.Context()))

		ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
		defer cancel()

		start := time.Now()

		require.ErrorIs(t, limiter.Wait(ctx), ratelimit.ErrLimited)
		assert.Equal(t, time.Duration(0), time.Since(start))

		require.NoError(t, limiter.Wait(t.Context()))
		assert.Equal(t, time.Second, time.Since(start))
		assert.Equal(t, map[string]int64{allowed: 1, delayed: 1, rejected: 1}, decisions(t, reader))
	})
}

func TestCancelWhileWaitingReturnsToken(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		limiter, _ := newLimiter(t, 1, 1)
		require.NoError(t, limiter.Wait(t.Context()))

		ctx, cancel := context.WithCancel(t.Context())
		start := time.Now()

		go func() {
			time.Sleep(100 * time.Millisecond)
			cancel()
		}()

		err := limiter.Wait(ctx)
		require.ErrorIs(t, err, ratelimit.ErrLimited)
		require.ErrorIs(t, err, context.Canceled)
		assert.Equal(t, 100*time.Millisecond, time.Since(start))

		require.NoError(t, limiter.Wait(t.Context()))
		assert.Equal(t, time.Second, time.Since(start))
	})
}

func TestCancelledContextIsRejected(t *testing.T) {
	limiter, reader := newLimiter(t, 1, 1)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	require.ErrorIs(t, limiter.Wait(ctx), context.Canceled)
	assert.Equal(t, map[string]int64{rejected: 1}, decisions(t, reader))
}
