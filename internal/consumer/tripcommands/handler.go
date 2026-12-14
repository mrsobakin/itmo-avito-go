package tripcommands

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/mrsobakin/itmo-avito-go/internal/domain/trip"
	"github.com/mrsobakin/itmo-avito-go/internal/infra/kafka"
)

const (
	resultOK        = "ok"
	resultDuplicate = "duplicate"
	resultDLQ       = "dlq"

	reasonMalformed  = "malformed"
	reasonInvalid    = "invalid"
	reasonDriverBusy = "driver_busy"
	reasonFailed     = "processing_failed"
)

type Handler struct {
	usecase  usecase
	dlq      producer
	dlqTopic string
	consumed metric.Int64Counter
	logger   *slog.Logger
	now      func() time.Time
}

func New(
	usecase usecase,
	dlq producer,
	dlqTopic string,
	meter metric.Meter,
	logger *slog.Logger,
	now func() time.Time,
) (*Handler, error) {
	consumed, err := meter.Int64Counter("tripgo.commands.consumed",
		metric.WithUnit("{command}"), metric.WithDescription("Outcome of processing trip commands."))
	if err != nil {
		return nil, fmt.Errorf("create consumed commands counter: %w", err)
	}

	return &Handler{usecase: usecase, dlq: dlq, dlqTopic: dlqTopic, consumed: consumed, logger: logger, now: now}, nil
}

func (h *Handler) Handle(ctx context.Context, msg kafka.Message) error {
	input, err := decode(msg.Value)
	if err != nil {
		return h.sendToDLQ(ctx, msg, err)
	}

	result, err := h.usecase.Create(ctx, input)
	if err != nil {
		return h.sendToDLQ(ctx, msg, err)
	}

	if !result.Created {
		h.count(ctx, resultDuplicate)
		h.logger.InfoContext(ctx, "duplicate trip command skipped", "command_id", input.CommandID)

		return nil
	}

	h.count(ctx, resultOK)

	return nil
}

func (h *Handler) sendToDLQ(ctx context.Context, msg kafka.Message, cause error) error {
	reason := reasonOf(cause)

	headers := append([]kafka.Header(nil), msg.Headers...)
	headers = append(headers,
		header("dlq.reason", reason),
		header("dlq.error", cause.Error()),
		header("dlq.original_topic", msg.Topic),
		header("dlq.original_partition", strconv.Itoa(int(msg.Partition))),
		header("dlq.original_offset", strconv.FormatInt(msg.Offset, 10)),
		header("dlq.occurred_at", h.now().UTC().Format(time.RFC3339)),
	)

	err := h.dlq.Publish(ctx, kafka.Message{Topic: h.dlqTopic, Key: msg.Key, Value: msg.Value, Headers: headers})
	if err != nil {
		return fmt.Errorf("send command to DLQ: %w", err)
	}

	h.count(ctx, resultDLQ)
	h.logger.ErrorContext(ctx, "trip command sent to DLQ",
		"reason", reason,
		"error", cause,
		"topic", msg.Topic,
		"partition", msg.Partition,
		"offset", msg.Offset,
	)

	return nil
}

func (h *Handler) count(ctx context.Context, result string) {
	h.consumed.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
}

func reasonOf(err error) string {
	if _, ok := errors.AsType[*trip.ValidationError](err); ok {
		return reasonInvalid
	}

	switch {
	case errors.Is(err, errMalformed):
		return reasonMalformed
	case errors.Is(err, trip.ErrDriverBusy):
		return reasonDriverBusy
	default:
		return reasonFailed
	}
}

func header(key, value string) kafka.Header {
	return kafka.Header{Key: key, Value: []byte(value)}
}
