package tripcommands_test

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.uber.org/mock/gomock"

	"github.com/mrsobakin/itmo-avito-go/internal/consumer/tripcommands"
	"github.com/mrsobakin/itmo-avito-go/internal/domain/trip"
	"github.com/mrsobakin/itmo-avito-go/internal/infra/kafka"
	"github.com/mrsobakin/itmo-avito-go/internal/model"
)

const (
	commandsTopic = "trip.commands.v1"
	dlqTopic      = "trip.commands.v1.dlq"

	reasonMalformed = "malformed"
	reasonInvalid   = "invalid"

	commandID = "3a7c1e55-2f90-4b6d-9a11-6d4e0f2b8c73"
	userID    = "5cb72c04-7650-45c9-a79b-bcdba0631e0c"
	driverID  = "8860b315-ec86-42eb-a17c-7c163d721ff5"

	validCommand = `{
		"command_id": "` + commandID + `",
		"user_id": "` + userID + `",
		"driver_id": "` + driverID + `",
		"start_point": {"latitude": 59.9398, "longitude": 30.3146},
		"end_point": {"latitude": 59.9290, "longitude": 30.3626},
		"price": 1450,
		"issued_at": "2026-08-24T12:00:00Z",
		"unknown_field": true
	}`
)

var now = time.Date(2026, 8, 24, 12, 0, 1, 0, time.UTC)

type deps struct {
	usecase *Mockusecase
	dlq     *Mockproducer
	reader  *sdkmetric.ManualReader
	handler *tripcommands.Handler
}

func newDeps(t *testing.T) deps {
	t.Helper()

	ctrl := gomock.NewController(t)
	d := deps{usecase: NewMockusecase(ctrl), dlq: NewMockproducer(ctrl), reader: sdkmetric.NewManualReader()}
	meter := sdkmetric.NewMeterProvider(sdkmetric.WithReader(d.reader)).Meter("test")

	var err error
	d.handler, err = tripcommands.New(d.usecase, d.dlq, dlqTopic, meter, slog.New(slog.DiscardHandler),
		func() time.Time { return now })
	require.NoError(t, err)

	return d
}

func message(value string, offset int64) kafka.Message {
	return kafka.Message{
		Topic:     commandsTopic,
		Partition: 2,
		Offset:    offset,
		Key:       []byte(driverID),
		Value:     []byte(value),
		Headers:   []kafka.Header{{Key: "content-type", Value: []byte("application/json")}},
	}
}

func expectedInput() model.CreateTripInput {
	id := uuid.MustParse(commandID)

	return model.CreateTripInput{
		Params: trip.Params{
			UserID:     uuid.MustParse(userID),
			DriverID:   uuid.MustParse(driverID),
			StartPoint: trip.Coordinates{Latitude: 59.9398, Longitude: 30.3146},
			EndPoint:   trip.Coordinates{Latitude: 59.9290, Longitude: 30.3626},
			Price:      1450,
		},
		CommandID: &id,
	}
}

func TestHandleCreatesTrip(t *testing.T) {
	d := newDeps(t)
	d.usecase.EXPECT().Create(gomock.Any(), expectedInput()).Return(model.CreateTripResult{Created: true}, nil)

	require.NoError(t, d.handler.Handle(t.Context(), message(validCommand, 1)))

	assert.Equal(t, map[string]int64{"ok": 1}, consumed(t, d.reader))
}

func TestHandleDuplicateDelivery(t *testing.T) {
	d := newDeps(t)
	first := d.usecase.EXPECT().Create(gomock.Any(), expectedInput()).Return(model.CreateTripResult{Created: true}, nil)
	d.usecase.EXPECT().Create(gomock.Any(), expectedInput()).After(first).Return(model.CreateTripResult{}, nil)

	require.NoError(t, d.handler.Handle(t.Context(), message(validCommand, 1)))
	require.NoError(t, d.handler.Handle(t.Context(), message(validCommand, 1)))

	assert.Equal(t, map[string]int64{"ok": 1, "duplicate": 1}, consumed(t, d.reader))
}

func TestHandleBrokenMessageGoesToDLQ(t *testing.T) {
	tests := []struct {
		name   string
		value  string
		reason string
		err    error
		errMsg string
	}{
		{name: "not json", value: `{"command_id":`, reason: reasonMalformed, errMsg: "malformed message"},
		{name: "wrong type", value: strings.Replace(validCommand, `1450`, `14.5`, 1), reason: reasonMalformed},
		{name: "bad uuid", value: strings.Replace(validCommand, userID, "nope", 1), reason: reasonMalformed},
		{name: "missing command id", value: strings.Replace(validCommand, `"command_id"`, `"other"`, 1), reason: reasonInvalid, errMsg: "command_id is required"},
		{name: "nil command id", value: strings.Replace(validCommand, commandID, uuid.Nil.String(), 1), reason: reasonInvalid},
		{name: "missing user", value: strings.Replace(validCommand, `"user_id"`, `"other"`, 1), reason: reasonInvalid},
		{name: "missing driver", value: strings.Replace(validCommand, `"driver_id"`, `"other"`, 1), reason: reasonInvalid},
		{name: "missing price", value: strings.Replace(validCommand, `"price"`, `"other"`, 1), reason: reasonInvalid},
		{name: "missing issued_at", value: strings.Replace(validCommand, `"issued_at"`, `"other"`, 1), reason: reasonInvalid},
		{name: "missing start", value: strings.Replace(validCommand, `"start_point"`, `"other"`, 1), reason: reasonInvalid},
		{name: "missing end longitude", value: strings.Replace(validCommand, `"longitude": 30.3626`, `"x": 1`, 1), reason: reasonInvalid, errMsg: "end_point.longitude is required"},
		{name: "domain validation", value: validCommand, err: &trip.ValidationError{Field: "price", Reason: "must be non-negative"}, reason: reasonInvalid},
		{name: "driver busy", value: validCommand, err: trip.ErrDriverBusy, reason: "driver_busy"},
		{name: "storage error", value: validCommand, err: errors.New("connection reset"), reason: "processing_failed"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d := newDeps(t)
			if tt.err != nil {
				d.usecase.EXPECT().Create(gomock.Any(), gomock.Any()).Return(model.CreateTripResult{}, tt.err)
			}

			var sent kafka.Message
			d.dlq.EXPECT().Publish(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, msg kafka.Message) error {
				sent = msg
				return nil
			})

			original := message(tt.value, 42)
			require.NoError(t, d.handler.Handle(t.Context(), original))

			assert.Equal(t, dlqTopic, sent.Topic)
			assert.Equal(t, original.Key, sent.Key)
			assert.Equal(t, original.Value, sent.Value)

			headers := map[string]string{}
			for _, h := range sent.Headers {
				headers[h.Key] = string(h.Value)
			}

			assert.NotEmpty(t, headers["dlq.error"])
			assert.Contains(t, headers["dlq.error"], tt.errMsg)
			delete(headers, "dlq.error")
			assert.Equal(t, map[string]string{
				"content-type":           "application/json",
				"dlq.reason":             tt.reason,
				"dlq.original_topic":     commandsTopic,
				"dlq.original_partition": "2",
				"dlq.original_offset":    "42",
				"dlq.occurred_at":        "2026-08-24T12:00:01Z",
			}, headers)
			assert.Equal(t, map[string]int64{"dlq": 1}, consumed(t, d.reader))
		})
	}
}

func TestHandleBrokenMessageDoesNotBlockNext(t *testing.T) {
	d := newDeps(t)
	d.dlq.EXPECT().Publish(gomock.Any(), gomock.Any()).Return(nil)
	d.usecase.EXPECT().Create(gomock.Any(), expectedInput()).Return(model.CreateTripResult{Created: true}, nil)

	require.NoError(t, d.handler.Handle(t.Context(), message("garbage", 1)))
	require.NoError(t, d.handler.Handle(t.Context(), message(validCommand, 2)))

	assert.Equal(t, map[string]int64{"dlq": 1, "ok": 1}, consumed(t, d.reader))
}

func TestHandleDLQUnavailable(t *testing.T) {
	d := newDeps(t)
	errBroker := errors.New("broker unavailable")
	d.dlq.EXPECT().Publish(gomock.Any(), gomock.Any()).Return(errBroker)

	err := d.handler.Handle(t.Context(), message("garbage", 1))

	require.ErrorIs(t, err, errBroker)
	assert.Empty(t, consumed(t, d.reader))
}

func consumed(t *testing.T, reader *sdkmetric.ManualReader) map[string]int64 {
	t.Helper()

	var data metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &data))

	result := map[string]int64{}
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name != "tripgo.commands.consumed" {
				continue
			}

			for _, point := range m.Data.(metricdata.Sum[int64]).DataPoints {
				value, _ := point.Attributes.Value(attribute.Key("result"))
				result[value.AsString()] = point.Value
			}
		}
	}

	return result
}
