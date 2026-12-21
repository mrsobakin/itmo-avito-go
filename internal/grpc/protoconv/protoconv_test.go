package protoconv_test

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/mrsobakin/itmo-avito-go/internal/domain/trip"
	tripv1 "github.com/mrsobakin/itmo-avito-go/internal/generated/trip/v1"
	"github.com/mrsobakin/itmo-avito-go/internal/grpc/protoconv"
)

var now = time.Date(2026, 8, 24, 12, 0, 0, 123000, time.UTC)

func TestTrip(t *testing.T) {
	finishedAt := now.Add(time.Hour)
	lastPositionAt := now.Add(30 * time.Minute)
	value := trip.Trip{
		ID:             uuid.New(),
		UserID:         uuid.New(),
		DriverID:       uuid.New(),
		StartPoint:     trip.Coordinates{Latitude: 55.75, Longitude: 37.61},
		EndPoint:       trip.Coordinates{Latitude: -59.93, Longitude: -30.33},
		Price:          1500,
		Status:         trip.StatusCompleted,
		StartedAt:      now,
		FinishedAt:     &finishedAt,
		LastPositionAt: &lastPositionAt,
	}

	got := protoconv.Trip(value)

	want := &tripv1.Trip{
		Id:             value.ID.String(),
		UserId:         value.UserID.String(),
		DriverId:       value.DriverID.String(),
		StartPoint:     &tripv1.Coordinates{Latitude: 55.75, Longitude: 37.61},
		EndPoint:       &tripv1.Coordinates{Latitude: -59.93, Longitude: -30.33},
		Price:          1500,
		Status:         tripv1.TripStatus_TRIP_STATUS_COMPLETED,
		StartedAt:      timestamppb.New(now),
		FinishedAt:     timestamppb.New(finishedAt),
		LastPositionAt: timestamppb.New(lastPositionAt),
	}
	assert.True(t, proto.Equal(want, got), "got %v", got)
	assert.Equal(t, now, got.GetStartedAt().AsTime())
}

func TestTripNilAndZeroTimes(t *testing.T) {
	got := protoconv.Trip(trip.Trip{Status: trip.StatusActive})

	assert.Equal(t, tripv1.TripStatus_TRIP_STATUS_ACTIVE, got.GetStatus())
	assert.Nil(t, got.GetStartedAt())
	assert.Nil(t, got.GetFinishedAt())
	assert.Nil(t, got.GetLastPositionAt())
}

func TestTripUnknownStatus(t *testing.T) {
	assert.Equal(t, tripv1.TripStatus_TRIP_STATUS_UNSPECIFIED, protoconv.Trip(trip.Trip{Status: "weird"}).GetStatus())
}

func TestPositions(t *testing.T) {
	value := trip.Position{ID: 7, TripID: uuid.New(), Coordinates: trip.Coordinates{Latitude: 1, Longitude: 2}, RecordedAt: now}

	got := protoconv.Positions([]trip.Position{value})

	want := &tripv1.ListPositionsResponse{Positions: []*tripv1.Position{{
		Id:          7,
		TripId:      value.TripID.String(),
		Coordinates: &tripv1.Coordinates{Latitude: 1, Longitude: 2},
		RecordedAt:  timestamppb.New(now),
	}}}
	assert.True(t, proto.Equal(want, got), "got %v", got)
}

func TestPositionsEmpty(t *testing.T) {
	got := protoconv.Positions(nil)

	assert.NotNil(t, got)
	assert.Empty(t, got.GetPositions())
}

func TestUUID(t *testing.T) {
	id := uuid.New()

	got, err := protoconv.UUID("trip_id", id.String())
	require.NoError(t, err)
	assert.Equal(t, id, got)

	for _, value := range []string{"", "nope", id.String() + "0"} {
		_, err := protoconv.UUID("trip_id", value)
		assertValidation(t, err, "trip_id")
	}
}

func TestCoordinates(t *testing.T) {
	got, err := protoconv.Coordinates("start_point", &tripv1.Coordinates{Latitude: 1.5, Longitude: -2.5})
	require.NoError(t, err)
	assert.Equal(t, trip.Coordinates{Latitude: 1.5, Longitude: -2.5}, got)

	_, err = protoconv.Coordinates("start_point", nil)
	assertValidation(t, err, "start_point")
}

func TestTime(t *testing.T) {
	got, err := protoconv.Time("recorded_at", timestamppb.New(now))
	require.NoError(t, err)
	assert.Equal(t, now, got)

	got, err = protoconv.Time("recorded_at", &timestamppb.Timestamp{})
	require.NoError(t, err)
	assert.Equal(t, time.Unix(0, 0).UTC(), got)

	_, err = protoconv.Time("recorded_at", nil)
	assertValidation(t, err, "recorded_at")

	_, err = protoconv.Time("recorded_at", &timestamppb.Timestamp{Nanos: -1})
	assertValidation(t, err, "recorded_at")
}

func assertValidation(t *testing.T, err error, field string) {
	t.Helper()

	validationErr, ok := err.(*trip.ValidationError)
	require.True(t, ok, "expected validation error, got %v", err)
	assert.Equal(t, field, validationErr.Field)
}
