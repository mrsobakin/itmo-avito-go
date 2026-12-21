//go:generate go tool mockgen -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}_test
package tripevents

import (
	"context"

	"github.com/mrsobakin/itmo-avito-go/internal/model"
)

type outbox interface {
	Add(ctx context.Context, event model.OutboxEvent) error
}
