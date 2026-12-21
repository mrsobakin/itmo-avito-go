package tripevents

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/propagation"

	"github.com/mrsobakin/itmo-avito-go/internal/domain/trip"
	"github.com/mrsobakin/itmo-avito-go/internal/model"
)

const (
	aggregateTrip          = "trip"
	eventTypeTripCompleted = "trip.completed"
	contentTypeJSON        = "application/json"
)

type tripCompletedEvent struct {
	EventID    uuid.UUID `json:"event_id"`
	EventType  string    `json:"event_type"`
	TripID     uuid.UUID `json:"trip_id"`
	UserID     uuid.UUID `json:"user_id"`
	DriverID   uuid.UUID `json:"driver_id"`
	Price      int64     `json:"price"`
	StartedAt  time.Time `json:"started_at"`
	FinishedAt time.Time `json:"finished_at"`
	OccurredAt time.Time `json:"occurred_at"`
}

type Publisher struct {
	outbox outbox
	now    func() time.Time
}

func New(outbox outbox, now func() time.Time) *Publisher {
	return &Publisher{outbox: outbox, now: now}
}

func (p *Publisher) TripCompleted(ctx context.Context, value trip.Trip) error {
	if value.FinishedAt == nil {
		return fmt.Errorf("trip %s is not finished", value.ID)
	}

	event := tripCompletedEvent{
		EventID:    uuid.New(),
		EventType:  eventTypeTripCompleted,
		TripID:     value.ID,
		UserID:     value.UserID,
		DriverID:   value.DriverID,
		Price:      value.Price,
		StartedAt:  value.StartedAt.UTC(),
		FinishedAt: value.FinishedAt.UTC(),
		OccurredAt: p.now().UTC(),
	}

	body, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("encode %s event: %w", event.EventType, err)
	}

	headers := propagation.MapCarrier{
		"event_type":   event.EventType,
		"event_id":     event.EventID.String(),
		"content-type": contentTypeJSON,
	}
	propagation.TraceContext{}.Inject(ctx, headers)

	return p.outbox.Add(ctx, model.OutboxEvent{
		ID:            event.EventID,
		AggregateType: aggregateTrip,
		AggregateID:   value.ID,
		EventType:     event.EventType,
		Payload:       body,
		Headers:       headers,
	})
}
