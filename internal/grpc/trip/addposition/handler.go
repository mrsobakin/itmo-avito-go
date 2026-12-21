package addposition

import (
	"context"

	"github.com/mrsobakin/itmo-avito-go/internal/domain/trip"
	tripv1 "github.com/mrsobakin/itmo-avito-go/internal/generated/trip/v1"
	"github.com/mrsobakin/itmo-avito-go/internal/grpc/protoconv"
	"github.com/mrsobakin/itmo-avito-go/internal/model"
)

type usecase interface {
	Save(ctx context.Context, input model.SavePositionInput) (trip.Position, error)
}

type Handler struct {
	usecase usecase
}

func New(usecase usecase) *Handler {
	return &Handler{usecase: usecase}
}

func (h *Handler) Handle(ctx context.Context, req *tripv1.AddPositionRequest) (*tripv1.Position, error) {
	input, err := toInput(req)
	if err != nil {
		return nil, err
	}

	value, err := h.usecase.Save(ctx, input)
	if err != nil {
		return nil, err
	}

	return protoconv.Position(value), nil
}

func toInput(req *tripv1.AddPositionRequest) (model.SavePositionInput, error) {
	tripID, err := protoconv.UUID("trip_id", req.GetTripId())
	if err != nil {
		return model.SavePositionInput{}, err
	}

	coordinates, err := protoconv.Coordinates("coordinates", req.GetCoordinates())
	if err != nil {
		return model.SavePositionInput{}, err
	}

	recordedAt, err := protoconv.Time("recorded_at", req.GetRecordedAt())
	if err != nil {
		return model.SavePositionInput{}, err
	}

	return model.SavePositionInput{TripID: tripID, Coordinates: coordinates, RecordedAt: recordedAt}, nil
}
