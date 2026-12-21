package outbox

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
	"go.uber.org/goleak"
	"go.uber.org/mock/gomock"

	"github.com/mrsobakin/itmo-avito-go/internal/infra/kafka"
	"github.com/mrsobakin/itmo-avito-go/internal/infra/retry"
	"github.com/mrsobakin/itmo-avito-go/internal/model"
)

const (
	topic        = "trip.events.v1"
	pollInterval = time.Second
	batchSize    = 3
)

var errBroker = errors.New("broker unavailable")

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

type env struct {
	service  *Service
	events   *MockeventRepository
	producer *Mockproducer
	metrics  *sdkmetric.ManualReader
}

func newEnv(t *testing.T) env {
	t.Helper()

	ctrl := gomock.NewController(t)
	tx := NewMocktxManager(ctrl)
	tx.EXPECT().Do(gomock.Any(), gomock.Any()).AnyTimes().
		DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error { return fn(ctx) })

	e := env{
		events:   NewMockeventRepository(ctrl),
		producer: NewMockproducer(ctrl),
		metrics:  sdkmetric.NewManualReader(),
	}

	service, err := New(Options{
		PollInterval: pollInterval,
		BatchSize:    batchSize,
		Topic:        topic,
		Backoff:      retry.Backoff{Initial: time.Second, Max: time.Minute, Multiplier: 2},
	}, Deps{
		Events:   e.events,
		Tx:       tx,
		Producer: e.producer,
		Meter:    sdkmetric.NewMeterProvider(sdkmetric.WithReader(e.metrics)).Meter("test"),
		Tracer:   noop.NewTracerProvider().Tracer("test"),
		Logger:   slog.New(slog.DiscardHandler),
	})
	require.NoError(t, err)
	e.service = service

	return e
}

func (e env) collect(t *testing.T) map[string]any {
	t.Helper()

	var data metricdata.ResourceMetrics
	require.NoError(t, e.metrics.Collect(context.Background(), &data))

	result := map[string]any{}
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			switch d := m.Data.(type) {
			case metricdata.Sum[int64]:
				for _, point := range d.DataPoints {
					value, _ := point.Attributes.Value("result")
					result[m.Name+"."+value.AsString()] = point.Value
				}
			case metricdata.Gauge[int64]:
				result[m.Name] = d.DataPoints[0].Value
			case metricdata.Gauge[float64]:
				result[m.Name] = d.DataPoints[0].Value
			}
		}
	}

	return result
}

func newEvent(attempts int) model.OutboxEvent {
	id := uuid.New()

	return model.OutboxEvent{
		ID:            id,
		AggregateType: "trip",
		AggregateID:   uuid.New(),
		EventType:     "trip.completed",
		Payload:       []byte(`{"event_id":"` + id.String() + `"}`),
		Headers:       map[string]string{"event_type": "trip.completed", "event_id": id.String()},
		Attempts:      attempts,
	}
}

func TestPublishBatchPublishesAndMarksEvents(t *testing.T) {
	e := newEnv(t)
	first, second := newEvent(0), newEvent(0)

	e.events.EXPECT().ClaimPending(gomock.Any(), uint64(batchSize)).Return([]model.OutboxEvent{first, second}, nil)

	got := make(chan kafka.Message, 2)
	e.producer.EXPECT().Publish(gomock.Any(), gomock.Any()).Times(2).
		DoAndReturn(func(_ context.Context, msg kafka.Message) error {
			got <- msg
			return nil
		})
	e.events.EXPECT().MarkPublished(gomock.Any(), gomock.InAnyOrder([]uuid.UUID{first.ID, second.ID})).Return(nil)

	full, failed, err := e.service.publishBatch(t.Context())

	require.NoError(t, err)
	assert.False(t, full)
	assert.Equal(t, 0, failed)

	close(got)

	messages := map[string]kafka.Message{}
	for msg := range got {
		messages[string(msg.Key)] = msg
	}

	msg := messages[first.AggregateID.String()]
	assert.Equal(t, topic, msg.Topic)
	assert.Equal(t, first.Payload, msg.Value)
	assert.Equal(t, []kafka.Header{
		{Key: "event_id", Value: []byte(first.ID.String())},
		{Key: "event_type", Value: []byte("trip.completed")},
	}, msg.Headers)

	assert.Equal(t, int64(2), e.collect(t)["tripgo.outbox.published.ok"])
}

func TestPublishBatchBrokerFailureKeepsEvent(t *testing.T) {
	e := newEnv(t)
	failing, ok := newEvent(2), newEvent(0)

	e.events.EXPECT().ClaimPending(gomock.Any(), uint64(batchSize)).Return([]model.OutboxEvent{failing, ok}, nil)
	e.producer.EXPECT().Publish(gomock.Any(), gomock.Any()).Times(2).
		DoAndReturn(func(_ context.Context, msg kafka.Message) error {
			if string(msg.Key) == failing.AggregateID.String() {
				return errBroker
			}

			return nil
		})
	e.events.EXPECT().MarkFailed(gomock.Any(), failing.ID, errBroker.Error(), 4*time.Second).Return(nil)
	e.events.EXPECT().MarkPublished(gomock.Any(), []uuid.UUID{ok.ID}).Return(nil)

	full, failed, err := e.service.publishBatch(t.Context())

	require.NoError(t, err)
	assert.False(t, full)
	assert.Equal(t, 1, failed)

	metrics := e.collect(t)
	assert.Equal(t, int64(1), metrics["tripgo.outbox.published.ok"])
	assert.Equal(t, int64(1), metrics["tripgo.outbox.published.error"])
}

func TestPublishBatchRepositoryErrorAbortsBatch(t *testing.T) {
	e := newEnv(t)
	event := newEvent(0)

	e.events.EXPECT().ClaimPending(gomock.Any(), uint64(batchSize)).Return([]model.OutboxEvent{event}, nil)
	e.producer.EXPECT().Publish(gomock.Any(), gomock.Any()).Return(nil)
	e.events.EXPECT().MarkPublished(gomock.Any(), gomock.Any()).Return(errors.New("connection reset"))

	_, _, err := e.service.publishBatch(t.Context())

	require.Error(t, err)
}

func TestPublishContinuesTrace(t *testing.T) {
	e := newEnv(t)

	_, span := sdktrace.NewTracerProvider().Tracer("test").Start(t.Context(), "finish")
	span.End()

	event := newEvent(0)
	event.Headers["traceparent"] = "00-" + span.SpanContext().TraceID().String() + "-" +
		span.SpanContext().SpanID().String() + "-01"

	e.producer.EXPECT().Publish(gomock.Any(), gomock.Any()).
		DoAndReturn(func(ctx context.Context, _ kafka.Message) error {
			assert.Equal(t, span.SpanContext().TraceID(), traceID(ctx))
			return nil
		})

	require.NoError(t, e.service.publishOne(t.Context(), event))
}

func TestLoopRetriesUntilBrokerRecovers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t)
		event := newEvent(0)
		start := time.Now()

		gomock.InOrder(
			e.events.EXPECT().ClaimPending(gomock.Any(), uint64(batchSize)).Return([]model.OutboxEvent{event}, nil),
			e.producer.EXPECT().Publish(gomock.Any(), gomock.Any()).Return(errBroker),
			e.events.EXPECT().MarkFailed(gomock.Any(), event.ID, errBroker.Error(), time.Second).Return(nil),
			e.events.EXPECT().Stats(gomock.Any()).Return(model.OutboxStats{Pending: 1, Oldest: &start}, nil),

			e.events.EXPECT().ClaimPending(gomock.Any(), uint64(batchSize)).Return(nil, nil),
			e.events.EXPECT().Stats(gomock.Any()).Return(model.OutboxStats{Pending: 1, Oldest: &start}, nil),

			e.events.EXPECT().ClaimPending(gomock.Any(), uint64(batchSize)).Return([]model.OutboxEvent{event}, nil),
			e.producer.EXPECT().Publish(gomock.Any(), gomock.Any()).Return(nil),
			e.events.EXPECT().MarkPublished(gomock.Any(), []uuid.UUID{event.ID}).Return(nil),
			e.events.EXPECT().Stats(gomock.Any()).Return(model.OutboxStats{}, nil),
		)

		e.service.Start(t.Context())

		time.Sleep(pollInterval)
		synctest.Wait()

		metrics := e.collect(t)
		assert.Equal(t, int64(1), metrics["tripgo.outbox.pending"])
		assert.InDelta(t, pollInterval.Seconds(), metrics["tripgo.outbox.age"], 1e-9)

		time.Sleep(2 * pollInterval)
		synctest.Wait()

		metrics = e.collect(t)
		assert.Equal(t, int64(0), metrics["tripgo.outbox.pending"])
		assert.InDelta(t, 0.0, metrics["tripgo.outbox.age"], 1e-9)
		assert.Equal(t, int64(1), metrics["tripgo.outbox.published.ok"])
		assert.Equal(t, int64(1), metrics["tripgo.outbox.published.error"])

		require.NoError(t, e.service.Stop(t.Context()))
	})
}

func TestLoopDrainsFullBatches(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t)
		full := []model.OutboxEvent{newEvent(0), newEvent(0), newEvent(0)}

		gomock.InOrder(
			e.events.EXPECT().ClaimPending(gomock.Any(), uint64(batchSize)).Return(full, nil),
			e.events.EXPECT().ClaimPending(gomock.Any(), uint64(batchSize)).Return(full[:1], nil),
			e.events.EXPECT().Stats(gomock.Any()).Return(model.OutboxStats{}, nil),
		)
		e.producer.EXPECT().Publish(gomock.Any(), gomock.Any()).Times(4).Return(nil)
		e.events.EXPECT().MarkPublished(gomock.Any(), gomock.Any()).Times(2).Return(nil)

		e.service.Start(t.Context())

		time.Sleep(pollInterval)
		synctest.Wait()

		require.NoError(t, e.service.Stop(t.Context()))
	})
}

func TestLoopStopsDrainingAfterFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t)
		full := []model.OutboxEvent{newEvent(0), newEvent(0), newEvent(0)}

		gomock.InOrder(
			e.events.EXPECT().ClaimPending(gomock.Any(), uint64(batchSize)).Return(full, nil),
			e.events.EXPECT().Stats(gomock.Any()).Return(model.OutboxStats{Pending: 3}, nil),
		)
		e.producer.EXPECT().Publish(gomock.Any(), gomock.Any()).Times(3).Return(errBroker)
		e.events.EXPECT().MarkFailed(gomock.Any(), gomock.Any(), gomock.Any(), time.Second).Times(3).Return(nil)

		e.service.Start(t.Context())

		time.Sleep(pollInterval)
		synctest.Wait()

		require.NoError(t, e.service.Stop(t.Context()))
	})
}

func TestStopWaitsForInflightBatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t)
		event := newEvent(0)
		release := make(chan struct{})

		e.events.EXPECT().ClaimPending(gomock.Any(), uint64(batchSize)).Return([]model.OutboxEvent{event}, nil)
		e.producer.EXPECT().Publish(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, _ kafka.Message) error {
			<-release
			return ctx.Err()
		})
		e.events.EXPECT().MarkPublished(gomock.Any(), []uuid.UUID{event.ID}).Return(nil)
		e.events.EXPECT().Stats(gomock.Any()).Return(model.OutboxStats{}, nil)

		e.service.Start(t.Context())
		time.Sleep(pollInterval)
		synctest.Wait()

		stopped := make(chan error)
		go func() { stopped <- e.service.Stop(t.Context()) }()

		synctest.Wait()
		close(release)

		require.NoError(t, <-stopped)
	})
}

func TestStopTimeoutCancelsInflightBatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t)

		e.events.EXPECT().ClaimPending(gomock.Any(), uint64(batchSize)).Return([]model.OutboxEvent{newEvent(0)}, nil)
		e.producer.EXPECT().Publish(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, _ kafka.Message) error {
			<-ctx.Done()
			return ctx.Err()
		})
		e.events.EXPECT().MarkFailed(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
			DoAndReturn(func(ctx context.Context, _ uuid.UUID, _ string, _ time.Duration) error { return ctx.Err() })
		e.events.EXPECT().Stats(gomock.Any()).DoAndReturn(func(ctx context.Context) (model.OutboxStats, error) {
			return model.OutboxStats{}, ctx.Err()
		})

		e.service.Start(t.Context())
		time.Sleep(pollInterval)
		synctest.Wait()

		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()

		require.ErrorIs(t, e.service.Stop(ctx), context.DeadlineExceeded)
		synctest.Wait()
	})
}

func traceID(ctx context.Context) trace.TraceID {
	return trace.SpanContextFromContext(ctx).TraceID()
}
