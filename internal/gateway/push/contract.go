//go:generate go tool mockgen -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}_test
package push

import (
	"context"

	"github.com/mrsobakin/itmo-avito-go/internal/infra/breaker"
)

type (
	limiter interface {
		Wait(ctx context.Context) error
	}

	circuitBreaker interface {
		Allow(ctx context.Context) (func(breaker.Outcome), error)
	}
)
