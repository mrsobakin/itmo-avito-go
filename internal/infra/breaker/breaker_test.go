package breaker_test

import (
	"context"
	"log/slog"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.uber.org/goleak"

	"github.com/mrsobakin/itmo-avito-go/internal/infra/breaker"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

const (
	openTimeout = 5 * time.Second

	closedToOpen     = "closed->open"
	openToHalfOpen   = "open->half_open"
	halfOpenToClosed = "half_open->closed"
	halfOpenToOpen   = "half_open->open"
)

func newBreaker(t *testing.T) (*breaker.Breaker, *sdkmetric.ManualReader) {
	t.Helper()

	reader := sdkmetric.NewManualReader()
	b, err := breaker.New(breaker.Options{
		FailureThreshold: 3,
		OpenTimeout:      openTimeout,
		SuccessThreshold: 2,
	}, sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("test"), slog.New(slog.DiscardHandler))
	require.NoError(t, err)

	return b, reader
}

func call(t *testing.T, b *breaker.Breaker, outcome breaker.Outcome) {
	t.Helper()

	done, err := b.Allow(t.Context())
	require.NoError(t, err)
	done(outcome)
}

func open(t *testing.T, b *breaker.Breaker) {
	t.Helper()

	for range 3 {
		call(t, b, breaker.Failure)
	}

	require.Equal(t, breaker.Open, b.State(t.Context()))
}

func transitions(t *testing.T, reader *sdkmetric.ManualReader) []string {
	t.Helper()

	var data metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &data))

	var result []string
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name != "tripgo.circuit_breaker.transitions" {
				continue
			}

			for _, point := range m.Data.(metricdata.Sum[int64]).DataPoints {
				from, _ := point.Attributes.Value("from")
				to, _ := point.Attributes.Value("to")
				for range point.Value {
					result = append(result, from.AsString()+"->"+to.AsString())
				}
			}
		}
	}

	return result
}

func TestFullCycle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b, reader := newBreaker(t)

		call(t, b, breaker.Failure)
		call(t, b, breaker.Failure)
		assert.Equal(t, breaker.Closed, b.State(t.Context()))

		call(t, b, breaker.Failure)
		assert.Equal(t, breaker.Open, b.State(t.Context()))

		_, err := b.Allow(t.Context())
		require.ErrorIs(t, err, breaker.ErrOpen)

		time.Sleep(openTimeout - time.Millisecond)
		assert.Equal(t, breaker.Open, b.State(t.Context()))

		time.Sleep(time.Millisecond)
		assert.Equal(t, breaker.HalfOpen, b.State(t.Context()))

		call(t, b, breaker.Success)
		assert.Equal(t, breaker.HalfOpen, b.State(t.Context()))

		call(t, b, breaker.Success)
		assert.Equal(t, breaker.Closed, b.State(t.Context()))

		assert.ElementsMatch(t, []string{closedToOpen, openToHalfOpen, halfOpenToClosed}, transitions(t, reader))
	})
}

func TestFailedProbeReopens(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b, reader := newBreaker(t)
		open(t, b)

		time.Sleep(openTimeout)
		call(t, b, breaker.Success)
		call(t, b, breaker.Failure)
		assert.Equal(t, breaker.Open, b.State(t.Context()))

		_, err := b.Allow(t.Context())
		require.ErrorIs(t, err, breaker.ErrOpen)

		time.Sleep(openTimeout)
		assert.Equal(t, breaker.HalfOpen, b.State(t.Context()))

		assert.ElementsMatch(t, []string{
			closedToOpen, openToHalfOpen, halfOpenToOpen, openToHalfOpen,
		}, transitions(t, reader))
	})
}

func TestSuccessResetsFailureCount(t *testing.T) {
	b, _ := newBreaker(t)

	call(t, b, breaker.Failure)
	call(t, b, breaker.Failure)
	call(t, b, breaker.Success)
	call(t, b, breaker.Failure)
	call(t, b, breaker.Failure)

	assert.Equal(t, breaker.Closed, b.State(t.Context()))
}

func TestIgnoredOutcomeDoesNotCount(t *testing.T) {
	b, _ := newBreaker(t)

	for range 10 {
		call(t, b, breaker.Ignored)
	}

	assert.Equal(t, breaker.Closed, b.State(t.Context()))
}

func TestHalfOpenLimitsProbes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b, _ := newBreaker(t)
		open(t, b)
		time.Sleep(openTimeout)

		first, err := b.Allow(t.Context())
		require.NoError(t, err)
		second, err := b.Allow(t.Context())
		require.NoError(t, err)

		_, err = b.Allow(t.Context())
		require.ErrorIs(t, err, breaker.ErrOpen)

		first(breaker.Ignored)
		third, err := b.Allow(t.Context())
		require.NoError(t, err)

		second(breaker.Success)
		third(breaker.Success)
		assert.Equal(t, breaker.Closed, b.State(t.Context()))
	})
}

func TestOutcomeFromPreviousStateIsIgnored(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b, _ := newBreaker(t)

		late, err := b.Allow(t.Context())
		require.NoError(t, err)

		open(t, b)
		time.Sleep(openTimeout)

		probe, err := b.Allow(t.Context())
		require.NoError(t, err)

		late(breaker.Failure)
		assert.Equal(t, breaker.HalfOpen, b.State(t.Context()))

		probe(breaker.Success)
		call(t, b, breaker.Success)
		assert.Equal(t, breaker.Closed, b.State(t.Context()))
	})
}

func TestConcurrentCalls(t *testing.T) {
	b, _ := newBreaker(t)

	var wg sync.WaitGroup
	for i := range 100 {
		wg.Go(func() {
			done, err := b.Allow(t.Context())
			if err != nil {
				return
			}

			if i%2 == 0 {
				done(breaker.Failure)
			} else {
				done(breaker.Success)
			}
		})
	}

	wg.Wait()

	assert.Contains(t, []breaker.State{breaker.Closed, breaker.Open}, b.State(t.Context()))
}
