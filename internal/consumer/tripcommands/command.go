package tripcommands

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/mrsobakin/itmo-avito-go/internal/domain/trip"
	"github.com/mrsobakin/itmo-avito-go/internal/model"
)

var errMalformed = errors.New("malformed message")

type coordinates struct {
	Latitude  *float64 `json:"latitude"`
	Longitude *float64 `json:"longitude"`
}

type createTripCommand struct {
	CommandID  *uuid.UUID   `json:"command_id"`
	UserID     *uuid.UUID   `json:"user_id"`
	DriverID   *uuid.UUID   `json:"driver_id"`
	StartPoint *coordinates `json:"start_point"`
	EndPoint   *coordinates `json:"end_point"`
	Price      *int64       `json:"price"`
	IssuedAt   *time.Time   `json:"issued_at"`
}

func decode(data []byte) (model.CreateTripInput, error) {
	var cmd createTripCommand
	if err := json.Unmarshal(data, &cmd); err != nil {
		return model.CreateTripInput{}, fmt.Errorf("%w: %w", errMalformed, err)
	}

	if err := cmd.validate(); err != nil {
		return model.CreateTripInput{}, err
	}

	return model.CreateTripInput{
		Params: trip.Params{
			UserID:     *cmd.UserID,
			DriverID:   *cmd.DriverID,
			StartPoint: cmd.StartPoint.toDomain(),
			EndPoint:   cmd.EndPoint.toDomain(),
			Price:      *cmd.Price,
		},
		CommandID: cmd.CommandID,
	}, nil
}

func (c createTripCommand) validate() error {
	switch {
	case c.CommandID == nil || *c.CommandID == uuid.Nil:
		return required("command_id")
	case c.UserID == nil:
		return required("user_id")
	case c.DriverID == nil:
		return required("driver_id")
	case c.Price == nil:
		return required("price")
	case c.IssuedAt == nil:
		return required("issued_at")
	}

	if err := c.StartPoint.validate("start_point"); err != nil {
		return err
	}

	return c.EndPoint.validate("end_point")
}

func (c *coordinates) validate(field string) error {
	switch {
	case c == nil:
		return required(field)
	case c.Latitude == nil:
		return required(field + ".latitude")
	case c.Longitude == nil:
		return required(field + ".longitude")
	}

	return nil
}

func (c *coordinates) toDomain() trip.Coordinates {
	return trip.Coordinates{Latitude: *c.Latitude, Longitude: *c.Longitude}
}

func required(field string) error {
	return &trip.ValidationError{Field: field, Reason: "is required"}
}
