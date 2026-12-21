package tripevents_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.uber.org/goleak"
	"go.uber.org/mock/gomock"

	"github.com/mrsobakin/itmo-avito-go/internal/domain/trip"
	"github.com/mrsobakin/itmo-avito-go/internal/model"
	"github.com/mrsobakin/itmo-avito-go/internal/producer/tripevents"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

var now = time.Date(2026, 8, 24, 12, 18, 0, 0, time.UTC)

func newPublisher(t *testing.T) (*tripevents.Publisher, *Mockoutbox) {
	t.Helper()

	outbox := NewMockoutbox(gomock.NewController(t))

	return tripevents.New(outbox, func() time.Time { return now }), outbox
}

func completedTrip() trip.Trip {
	finishedAt := now
	return trip.Trip{
		ID:         uuid.New(),
		UserID:     uuid.New(),
		DriverID:   uuid.New(),
		Price:      1450,
		Status:     trip.StatusCompleted,
		StartedAt:  now.Add(-18 * time.Minute),
		FinishedAt: &finishedAt,
	}
}

func TestTripCompleted(t *testing.T) {
	publisher, outbox := newPublisher(t)
	value := completedTrip()

	var got model.OutboxEvent
	outbox.EXPECT().Add(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, event model.OutboxEvent) error {
		got = event
		return nil
	})

	require.NoError(t, publisher.TripCompleted(t.Context(), value))

	assert.Equal(t, "trip", got.AggregateType)
	assert.Equal(t, value.ID, got.AggregateID)
	assert.Equal(t, "trip.completed", got.EventType)

	var body map[string]any
	require.NoError(t, json.Unmarshal(got.Payload, &body))

	assert.Equal(t, map[string]any{
		"event_id":    got.ID.String(),
		"event_type":  "trip.completed",
		"trip_id":     value.ID.String(),
		"user_id":     value.UserID.String(),
		"driver_id":   value.DriverID.String(),
		"price":       float64(1450),
		"started_at":  "2026-08-24T12:00:00Z",
		"finished_at": "2026-08-24T12:18:00Z",
		"occurred_at": "2026-08-24T12:18:00Z",
	}, body)

	assert.Equal(t, map[string]string{
		"event_type":   "trip.completed",
		"event_id":     got.ID.String(),
		"content-type": "application/json",
	}, got.Headers)
}

func TestTripCompletedStoresTraceContext(t *testing.T) {
	publisher, outbox := newPublisher(t)

	ctx, span := sdktrace.NewTracerProvider().Tracer("test").Start(t.Context(), "finish")
	defer span.End()

	var got model.OutboxEvent
	outbox.EXPECT().Add(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, event model.OutboxEvent) error {
		got = event
		return nil
	})

	require.NoError(t, publisher.TripCompleted(ctx, completedTrip()))

	assert.Contains(t, got.Headers["traceparent"], span.SpanContext().TraceID().String())
}

func TestTripCompletedNewEventIDEachTime(t *testing.T) {
	publisher, outbox := newPublisher(t)

	ids := map[uuid.UUID]bool{}
	outbox.EXPECT().Add(gomock.Any(), gomock.Any()).Times(2).DoAndReturn(func(_ context.Context, event model.OutboxEvent) error {
		ids[event.ID] = true
		return nil
	})

	value := completedTrip()
	require.NoError(t, publisher.TripCompleted(t.Context(), value))
	require.NoError(t, publisher.TripCompleted(t.Context(), value))

	assert.Len(t, ids, 2)
}

func TestTripCompletedOutboxError(t *testing.T) {
	publisher, outbox := newPublisher(t)
	errDB := errors.New("db unavailable")
	outbox.EXPECT().Add(gomock.Any(), gomock.Any()).Return(errDB)

	require.ErrorIs(t, publisher.TripCompleted(t.Context(), completedTrip()), errDB)
}

func TestTripCompletedRejectsActiveTrip(t *testing.T) {
	publisher, _ := newPublisher(t)
	value := completedTrip()
	value.FinishedAt = nil

	require.Error(t, publisher.TripCompleted(t.Context(), value))
}
