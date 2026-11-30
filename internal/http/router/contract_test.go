//go:generate go tool mockgen -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}
package router_test

import (
	"context"

	"github.com/google/uuid"

	"github.com/mrsobakin/itmo-avito-go/internal/domain/trip"
	"github.com/mrsobakin/itmo-avito-go/internal/model"
)

type trips interface {
	Create(ctx context.Context, input model.CreateTripInput) (model.CreateTripResult, error)
	Get(ctx context.Context, id uuid.UUID) (trip.Trip, error)
	Finish(ctx context.Context, id uuid.UUID) (trip.Trip, error)
	Save(ctx context.Context, input model.SavePositionInput) (trip.Position, error)
	List(ctx context.Context, tripID uuid.UUID) ([]trip.Position, error)
}

type pinger interface {
	Ping(ctx context.Context) error
}

var (
	_ trips  = (*Mocktrips)(nil)
	_ pinger = (*Mockpinger)(nil)
)
