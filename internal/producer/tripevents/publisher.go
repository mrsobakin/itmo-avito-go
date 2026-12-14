package tripevents

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/mrsobakin/itmo-avito-go/internal/domain/trip"
	"github.com/mrsobakin/itmo-avito-go/internal/infra/kafka"
)

const (
	eventTypeTripCompleted = "trip.completed"
	contentTypeJSON        = "application/json"

	resultOK    = "ok"
	resultError = "error"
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
	producer  producer
	topic     string
	published metric.Int64Counter
	now       func() time.Time
}

func New(producer producer, topic string, meter metric.Meter, now func() time.Time) (*Publisher, error) {
	published, err := meter.Int64Counter("tripgo.events.published",
		metric.WithUnit("{event}"), metric.WithDescription("Outcome of publishing domain events."))
	if err != nil {
		return nil, fmt.Errorf("create published events counter: %w", err)
	}

	return &Publisher{producer: producer, topic: topic, published: published, now: now}, nil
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

	err := p.publish(context.WithoutCancel(ctx), event)

	result := resultOK
	if err != nil {
		result = resultError
	}

	p.published.Add(ctx, 1, metric.WithAttributes(
		attribute.String("event_type", eventTypeTripCompleted),
		attribute.String("result", result),
	))

	return err
}

func (p *Publisher) publish(ctx context.Context, event tripCompletedEvent) error {
	body, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("encode %s event: %w", event.EventType, err)
	}

	return p.producer.Publish(ctx, kafka.Message{
		Topic: p.topic,
		Key:   []byte(event.TripID.String()),
		Value: body,
		Headers: []kafka.Header{
			{Key: "event_type", Value: []byte(event.EventType)},
			{Key: "event_id", Value: []byte(event.EventID.String())},
			{Key: "content-type", Value: []byte(contentTypeJSON)},
		},
	})
}
