//go:generate go tool mockgen -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}
package outbox

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/mrsobakin/itmo-avito-go/internal/infra/kafka"
	"github.com/mrsobakin/itmo-avito-go/internal/model"
)

type (
	eventRepository interface {
		ClaimPending(ctx context.Context, limit uint64) ([]model.OutboxEvent, error)
		MarkPublished(ctx context.Context, ids []uuid.UUID) error
		MarkFailed(ctx context.Context, id uuid.UUID, cause string, retryIn time.Duration) error
		Stats(ctx context.Context) (model.OutboxStats, error)
	}

	txManager interface {
		Do(ctx context.Context, fn func(ctx context.Context) error) error
	}

	producer interface {
		Publish(ctx context.Context, msg kafka.Message) error
	}
)
