package kafka

import (
	"context"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	semconv "go.opentelemetry.io/otel/semconv/v1.40.0"
	"go.opentelemetry.io/otel/trace"
)

var publishDurationBuckets = []float64{0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5}

type Producer struct {
	client   *kgo.Client
	timeout  time.Duration
	tracer   trace.Tracer
	duration metric.Float64Histogram
}

func NewProducer(brokers []string, timeout time.Duration, tracer trace.Tracer, meter metric.Meter) (*Producer, error) {
	duration, err := meter.Float64Histogram("messaging.publish.duration",
		metric.WithUnit("s"),
		metric.WithDescription("Duration of publishing a message to the broker."),
		metric.WithExplicitBucketBoundaries(publishDurationBuckets...))
	if err != nil {
		return nil, fmt.Errorf("create publish duration histogram: %w", err)
	}

	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.RecordDeliveryTimeout(timeout))
	if err != nil {
		return nil, fmt.Errorf("create kafka producer: %w", err)
	}

	return &Producer{client: client, timeout: timeout, tracer: tracer, duration: duration}, nil
}

func (p *Producer) Publish(ctx context.Context, msg Message) error {
	destination := semconv.MessagingDestinationName(msg.Topic)

	ctx, span := p.tracer.Start(ctx, "publish "+msg.Topic,
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(semconv.MessagingSystemKafka, semconv.MessagingOperationTypeSend, destination))
	defer span.End()

	msg.Headers = append([]Header(nil), msg.Headers...)
	propagation.TraceContext{}.Inject(ctx, headerCarrier{&msg.Headers})

	ctx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()

	start := time.Now()
	err := p.produce(ctx, toRecord(msg))
	p.duration.Record(ctx, time.Since(start).Seconds(), metric.WithAttributeSet(attribute.NewSet(destination)))

	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "publish")

		return fmt.Errorf("publish to %s: %w", msg.Topic, err)
	}

	return nil
}

func (p *Producer) produce(ctx context.Context, record *kgo.Record) error {
	done := make(chan error, 1)
	p.client.Produce(ctx, record, func(_ *kgo.Record, err error) { done <- err })

	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p *Producer) Close() {
	p.client.Close()
}
