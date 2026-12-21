package outbox

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

const (
	resultOK    = "ok"
	resultError = "error"
)

type metrics struct {
	published metric.Int64Counter
	pending   atomic.Int64
	oldest    atomic.Int64
}

func newMetrics(meter metric.Meter) (*metrics, error) {
	m := &metrics{}

	published, publishedErr := meter.Int64Counter("tripgo.outbox.published",
		metric.WithUnit("{event}"), metric.WithDescription("Outcome of publishing outbox events to the broker."))
	pending, pendingErr := meter.Int64ObservableGauge("tripgo.outbox.pending",
		metric.WithUnit("{event}"), metric.WithDescription("Outbox events that are not published yet."))
	age, ageErr := meter.Float64ObservableGauge("tripgo.outbox.age",
		metric.WithUnit("s"), metric.WithDescription("Age of the oldest unpublished outbox event."))

	if err := errors.Join(publishedErr, pendingErr, ageErr); err != nil {
		return nil, fmt.Errorf("create outbox metrics: %w", err)
	}

	_, err := meter.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		o.ObserveInt64(pending, m.pending.Load())
		o.ObserveFloat64(age, m.age().Seconds())

		return nil
	}, pending, age)
	if err != nil {
		return nil, fmt.Errorf("register outbox gauges: %w", err)
	}

	m.published = published

	return m, nil
}

func (m *metrics) age() time.Duration {
	oldest := m.oldest.Load()
	if oldest == 0 {
		return 0
	}

	return max(0, time.Since(time.Unix(0, oldest)))
}

func (m *metrics) record(ctx context.Context, ok, failed int) {
	if ok > 0 {
		m.published.Add(ctx, int64(ok), metric.WithAttributes(attribute.String("result", resultOK)))
	}

	if failed > 0 {
		m.published.Add(ctx, int64(failed), metric.WithAttributes(attribute.String("result", resultError)))
	}
}
