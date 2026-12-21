package outbox

import (
	"context"
	"fmt"
	"strings"
	"time"

	sq "github.com/Masterminds/squirrel"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/mrsobakin/itmo-avito-go/internal/infra/postgres"
	"github.com/mrsobakin/itmo-avito-go/internal/model"
)

const (
	outboxTable = "outbox_events"
	maxErrorLen = 1024
)

type Repository struct {
	db db
}

func New(db db) *Repository {
	return &Repository{db: db}
}

func (r *Repository) Add(ctx context.Context, event model.OutboxEvent) error {
	headers := event.Headers
	if headers == nil {
		headers = map[string]string{}
	}

	err := r.db.Exec(ctx, postgres.SQL.Insert(outboxTable).
		Columns("id", "aggregate_type", "aggregate_id", "event_type", "payload", "headers").
		Values(event.ID, event.AggregateType, event.AggregateID, event.EventType, string(event.Payload), headers))
	if err != nil {
		return fmt.Errorf("add outbox event: %w", err)
	}

	return nil
}

func (r *Repository) ClaimPending(ctx context.Context, limit uint64) ([]model.OutboxEvent, error) {
	query := postgres.SQL.
		Select("id", "aggregate_type", "aggregate_id", "event_type", "payload", "headers", "attempts").
		From(outboxTable+" e").
		Where("published_at IS NULL").
		Where("next_attempt_at <= now()").
		Where(`NOT EXISTS (
			SELECT 1 FROM `+outboxTable+` p
			WHERE p.aggregate_id = e.aggregate_id AND p.published_at IS NULL AND p.seq < e.seq
		)`).
		OrderBy("next_attempt_at", "created_at").
		Limit(limit).
		Suffix("FOR UPDATE SKIP LOCKED")

	var events []model.OutboxEvent

	err := r.db.Query(ctx, query, func(row pgx.Row) error {
		var event model.OutboxEvent
		if err := row.Scan(&event.ID, &event.AggregateType, &event.AggregateID, &event.EventType,
			&event.Payload, &event.Headers, &event.Attempts); err != nil {
			return err
		}

		events = append(events, event)

		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("claim outbox events: %w", err)
	}

	return events, nil
}

func (r *Repository) MarkPublished(ctx context.Context, ids []uuid.UUID) error {
	err := r.db.Exec(ctx, postgres.SQL.Update(outboxTable).
		Set("published_at", sq.Expr("clock_timestamp()")).
		Where("id = ANY(?)", ids))
	if err != nil {
		return fmt.Errorf("mark outbox events published: %w", err)
	}

	return nil
}

func (r *Repository) MarkFailed(ctx context.Context, id uuid.UUID, cause string, retryIn time.Duration) error {
	cause = strings.ReplaceAll(cause, "\x00", "")
	if len(cause) > maxErrorLen {
		cause = cause[:maxErrorLen]
	}

	cause = strings.ToValidUTF8(cause, "")

	err := r.db.Exec(ctx, postgres.SQL.Update(outboxTable).
		Set("attempts", sq.Expr("attempts + 1")).
		Set("last_error", cause).
		Set("next_attempt_at", sq.Expr("clock_timestamp() + make_interval(secs => ?)", retryIn.Seconds())).
		Where(sq.Eq{"id": id}))
	if err != nil {
		return fmt.Errorf("mark outbox event failed: %w", err)
	}

	return nil
}

func (r *Repository) Stats(ctx context.Context) (model.OutboxStats, error) {
	var stats model.OutboxStats

	err := r.db.QueryRow(ctx, postgres.SQL.Select("count(*)", "min(created_at)").
		From(outboxTable).
		Where("published_at IS NULL"),
		&stats.Pending, &stats.Oldest)
	if err != nil {
		return model.OutboxStats{}, fmt.Errorf("read outbox stats: %w", err)
	}

	return stats, nil
}
