package create

import (
	"context"

	"github.com/mrsobakin/itmo-avito-go/internal/domain/trip"
	tripv1 "github.com/mrsobakin/itmo-avito-go/internal/generated/trip/v1"
	"github.com/mrsobakin/itmo-avito-go/internal/grpc/protoconv"
	"github.com/mrsobakin/itmo-avito-go/internal/model"
)

type usecase interface {
	Create(ctx context.Context, input model.CreateTripInput) (model.CreateTripResult, error)
}

type Handler struct {
	usecase usecase
}

func New(usecase usecase) *Handler {
	return &Handler{usecase: usecase}
}

func (h *Handler) Handle(ctx context.Context, req *tripv1.CreateTripRequest) (*tripv1.Trip, error) {
	params, err := toParams(req)
	if err != nil {
		return nil, err
	}

	result, err := h.usecase.Create(ctx, model.CreateTripInput{Params: params})
	if err != nil {
		return nil, err
	}

	return protoconv.Trip(result.Trip), nil
}

func toParams(req *tripv1.CreateTripRequest) (trip.Params, error) {
	userID, err := protoconv.UUID("user_id", req.GetUserId())
	if err != nil {
		return trip.Params{}, err
	}

	driverID, err := protoconv.UUID("driver_id", req.GetDriverId())
	if err != nil {
		return trip.Params{}, err
	}

	start, err := protoconv.Coordinates("start_point", req.GetStartPoint())
	if err != nil {
		return trip.Params{}, err
	}

	end, err := protoconv.Coordinates("end_point", req.GetEndPoint())
	if err != nil {
		return trip.Params{}, err
	}

	return trip.Params{
		UserID:     userID,
		DriverID:   driverID,
		StartPoint: start,
		EndPoint:   end,
		Price:      req.GetPrice(),
	}, nil
}
