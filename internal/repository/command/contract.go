package command

import (
	"context"

	sq "github.com/Masterminds/squirrel"
)

type db interface {
	QueryRow(ctx context.Context, builder sq.Sqlizer, destination ...any) error
}
