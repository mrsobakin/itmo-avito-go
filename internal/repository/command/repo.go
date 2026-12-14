package command

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/mrsobakin/itmo-avito-go/internal/infra/postgres"
)

const commandsTable = "processed_commands"

type Repository struct {
	db db
}

func New(db db) *Repository {
	return &Repository{db: db}
}

func (r *Repository) Save(ctx context.Context, commandID, tripID uuid.UUID) (bool, error) {
	var inserted uuid.UUID

	err := r.db.QueryRow(ctx, postgres.SQL.Insert(commandsTable).
		Columns("command_id", "trip_id").
		Values(commandID, tripID).
		Suffix("ON CONFLICT (command_id) DO NOTHING RETURNING command_id"),
		&inserted)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}

	if err != nil {
		return false, fmt.Errorf("save processed command: %w", err)
	}

	return true, nil
}
