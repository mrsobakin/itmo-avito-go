//go:generate go tool mockgen -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}_test
package tripevents

import (
	"context"

	"github.com/mrsobakin/itmo-avito-go/internal/infra/kafka"
)

type producer interface {
	Publish(ctx context.Context, msg kafka.Message) error
}
