package listpositions

import (
	"context"

	"github.com/google/uuid"

	"github.com/mrsobakin/itmo-avito-go/internal/domain/trip"
	tripv1 "github.com/mrsobakin/itmo-avito-go/internal/generated/trip/v1"
	"github.com/mrsobakin/itmo-avito-go/internal/grpc/protoconv"
)

type usecase interface {
	List(ctx context.Context, tripID uuid.UUID) ([]trip.Position, error)
}

type Handler struct {
	usecase usecase
}

func New(usecase usecase) *Handler {
	return &Handler{usecase: usecase}
}

func (h *Handler) Handle(ctx context.Context, req *tripv1.ListPositionsRequest) (*tripv1.ListPositionsResponse, error) {
	tripID, err := protoconv.UUID("trip_id", req.GetTripId())
	if err != nil {
		return nil, err
	}

	positions, err := h.usecase.List(ctx, tripID)
	if err != nil {
		return nil, err
	}

	return protoconv.Positions(positions), nil
}
