//go:generate go tool mockgen -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}_test
package tripcommands

import (
	"context"

	"github.com/mrsobakin/itmo-avito-go/internal/infra/kafka"
	"github.com/mrsobakin/itmo-avito-go/internal/model"
)

type (
	usecase interface {
		Create(ctx context.Context, input model.CreateTripInput) (model.CreateTripResult, error)
	}

	producer interface {
		Publish(ctx context.Context, msg kafka.Message) error
	}
)
