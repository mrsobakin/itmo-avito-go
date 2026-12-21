package finish

import (
	"context"

	"github.com/google/uuid"

	"github.com/mrsobakin/itmo-avito-go/internal/domain/trip"
	tripv1 "github.com/mrsobakin/itmo-avito-go/internal/generated/trip/v1"
	"github.com/mrsobakin/itmo-avito-go/internal/grpc/protoconv"
)

type usecase interface {
	Finish(ctx context.Context, id uuid.UUID) (trip.Trip, error)
}

type Handler struct {
	usecase usecase
}

func New(usecase usecase) *Handler {
	return &Handler{usecase: usecase}
}

func (h *Handler) Handle(ctx context.Context, req *tripv1.FinishTripRequest) (*tripv1.Trip, error) {
	id, err := protoconv.UUID("trip_id", req.GetTripId())
	if err != nil {
		return nil, err
	}

	value, err := h.usecase.Finish(ctx, id)
	if err != nil {
		return nil, err
	}

	return protoconv.Trip(value), nil
}
