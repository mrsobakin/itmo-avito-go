package protoconv

import (
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/mrsobakin/itmo-avito-go/internal/domain/trip"
	tripv1 "github.com/mrsobakin/itmo-avito-go/internal/generated/trip/v1"
)

var statuses = map[trip.Status]tripv1.TripStatus{
	trip.StatusActive:    tripv1.TripStatus_TRIP_STATUS_ACTIVE,
	trip.StatusCompleted: tripv1.TripStatus_TRIP_STATUS_COMPLETED,
}

func Trip(value trip.Trip) *tripv1.Trip {
	return &tripv1.Trip{
		Id:             value.ID.String(),
		UserId:         value.UserID.String(),
		DriverId:       value.DriverID.String(),
		StartPoint:     coordinates(value.StartPoint),
		EndPoint:       coordinates(value.EndPoint),
		Price:          value.Price,
		Status:         statuses[value.Status],
		StartedAt:      timestamp(&value.StartedAt),
		FinishedAt:     timestamp(value.FinishedAt),
		LastPositionAt: timestamp(value.LastPositionAt),
	}
}

func Position(value trip.Position) *tripv1.Position {
	return &tripv1.Position{
		Id:          value.ID,
		TripId:      value.TripID.String(),
		Coordinates: coordinates(value.Coordinates),
		RecordedAt:  timestamp(&value.RecordedAt),
	}
}

func Positions(values []trip.Position) *tripv1.ListPositionsResponse {
	positions := make([]*tripv1.Position, 0, len(values))
	for _, value := range values {
		positions = append(positions, Position(value))
	}

	return &tripv1.ListPositionsResponse{Positions: positions}
}

func UUID(field, value string) (uuid.UUID, error) {
	id, err := uuid.Parse(value)
	if err != nil {
		return uuid.Nil, &trip.ValidationError{Field: field, Reason: "must be a valid UUID"}
	}

	return id, nil
}

func Coordinates(field string, value *tripv1.Coordinates) (trip.Coordinates, error) {
	if value == nil {
		return trip.Coordinates{}, required(field)
	}

	return trip.Coordinates{Latitude: value.GetLatitude(), Longitude: value.GetLongitude()}, nil
}

func Time(field string, value *timestamppb.Timestamp) (time.Time, error) {
	if value == nil {
		return time.Time{}, required(field)
	}

	if err := value.CheckValid(); err != nil {
		return time.Time{}, &trip.ValidationError{Field: field, Reason: "must be a valid timestamp"}
	}

	return value.AsTime(), nil
}

func coordinates(value trip.Coordinates) *tripv1.Coordinates {
	return &tripv1.Coordinates{Latitude: value.Latitude, Longitude: value.Longitude}
}

func timestamp(value *time.Time) *timestamppb.Timestamp {
	if value == nil || value.IsZero() {
		return nil
	}

	return timestamppb.New(*value)
}

func required(field string) error {
	return &trip.ValidationError{Field: field, Reason: "is required"}
}
