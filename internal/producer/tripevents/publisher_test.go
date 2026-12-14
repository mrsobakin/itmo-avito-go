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
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.uber.org/mock/gomock"

	"github.com/mrsobakin/itmo-avito-go/internal/domain/trip"
	"github.com/mrsobakin/itmo-avito-go/internal/infra/kafka"
	"github.com/mrsobakin/itmo-avito-go/internal/producer/tripevents"
)

const topic = "trip.events.v1"

var now = time.Date(2026, 8, 24, 12, 18, 0, 0, time.UTC)

func newPublisher(t *testing.T) (*tripevents.Publisher, *Mockproducer, *sdkmetric.ManualReader) {
	t.Helper()

	reader := sdkmetric.NewManualReader()
	meter := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("test")
	producer := NewMockproducer(gomock.NewController(t))

	publisher, err := tripevents.New(producer, topic, meter, func() time.Time { return now })
	require.NoError(t, err)

	return publisher, producer, reader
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
	publisher, producer, reader := newPublisher(t)
	value := completedTrip()

	var got kafka.Message
	producer.EXPECT().Publish(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, msg kafka.Message) error {
		got = msg
		return nil
	})

	require.NoError(t, publisher.TripCompleted(t.Context(), value))

	assert.Equal(t, topic, got.Topic)
	assert.Equal(t, value.ID.String(), string(got.Key))

	var body map[string]any
	require.NoError(t, json.Unmarshal(got.Value, &body))

	eventID, ok := got.Header("event_id")
	require.True(t, ok)
	require.NoError(t, uuid.Validate(eventID))

	assert.Equal(t, map[string]any{
		"event_id":    eventID,
		"event_type":  "trip.completed",
		"trip_id":     value.ID.String(),
		"user_id":     value.UserID.String(),
		"driver_id":   value.DriverID.String(),
		"price":       float64(1450),
		"started_at":  "2026-08-24T12:00:00Z",
		"finished_at": "2026-08-24T12:18:00Z",
		"occurred_at": "2026-08-24T12:18:00Z",
	}, body)

	eventType, _ := got.Header("event_type")
	contentType, _ := got.Header("content-type")
	assert.Equal(t, "trip.completed", eventType)
	assert.Equal(t, "application/json", contentType)
	assert.Len(t, got.Headers, 3)

	assert.Equal(t, map[string]int64{"ok": 1}, published(t, reader))
}

func TestTripCompletedNewEventIDEachTime(t *testing.T) {
	publisher, producer, _ := newPublisher(t)

	ids := map[string]bool{}
	producer.EXPECT().Publish(gomock.Any(), gomock.Any()).Times(2).DoAndReturn(func(_ context.Context, msg kafka.Message) error {
		id, _ := msg.Header("event_id")
		ids[id] = true
		return nil
	})

	value := completedTrip()
	require.NoError(t, publisher.TripCompleted(t.Context(), value))
	require.NoError(t, publisher.TripCompleted(t.Context(), value))

	assert.Len(t, ids, 2)
}

func TestTripCompletedPublishError(t *testing.T) {
	publisher, producer, reader := newPublisher(t)
	errBroker := errors.New("broker unavailable")
	producer.EXPECT().Publish(gomock.Any(), gomock.Any()).Return(errBroker)

	err := publisher.TripCompleted(t.Context(), completedTrip())

	require.ErrorIs(t, err, errBroker)
	assert.Equal(t, map[string]int64{"error": 1}, published(t, reader))
}

func TestTripCompletedIgnoresCallerCancellation(t *testing.T) {
	publisher, producer, _ := newPublisher(t)
	producer.EXPECT().Publish(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, _ kafka.Message) error {
		return ctx.Err()
	})

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	require.NoError(t, publisher.TripCompleted(ctx, completedTrip()))
}

func published(t *testing.T, reader *sdkmetric.ManualReader) map[string]int64 {
	t.Helper()

	var data metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &data))

	result := map[string]int64{}
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name != "tripgo.events.published" {
				continue
			}

			for _, point := range m.Data.(metricdata.Sum[int64]).DataPoints {
				eventType, _ := point.Attributes.Value(attribute.Key("event_type"))
				assert.Equal(t, "trip.completed", eventType.AsString())
				value, _ := point.Attributes.Value(attribute.Key("result"))
				result[value.AsString()] = point.Value
			}
		}
	}

	return result
}
