//go:build integration

package tripcommands_test

import (
	"context"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.uber.org/goleak"

	"github.com/mrsobakin/itmo-avito-go/internal/consumer/tripcommands"
	"github.com/mrsobakin/itmo-avito-go/internal/infra/kafka"
	"github.com/mrsobakin/itmo-avito-go/internal/infra/postgres"
	"github.com/mrsobakin/itmo-avito-go/internal/infra/postgres/pgtest"
	"github.com/mrsobakin/itmo-avito-go/internal/infra/postgres/transaction"
	"github.com/mrsobakin/itmo-avito-go/internal/infra/retry"
	commandrepo "github.com/mrsobakin/itmo-avito-go/internal/repository/command"
	idempotencyrepo "github.com/mrsobakin/itmo-avito-go/internal/repository/idempotency"
	triprepo "github.com/mrsobakin/itmo-avito-go/internal/repository/trip"
	"github.com/mrsobakin/itmo-avito-go/internal/usecase/trip/create"
)

const (
	brokerTimeout = 5 * time.Second
	waitTimeout   = 30 * time.Second
	pollInterval  = 50 * time.Millisecond
)

type pipeline struct {
	pool     *pgxpool.Pool
	topic    string
	dlqTopic string
	brokers  []string
	client   *kgo.Client
	spans    *tracetest.SpanRecorder
}

func newPipeline(t *testing.T) pipeline {
	t.Helper()

	brokers := strings.Split(os.Getenv("BROKER_BROKERS"), ",")
	require.NotEmpty(t, brokers[0], "BROKER_BROKERS is required for integration tests")

	p := pipeline{
		pool:     pgtest.Pool(t),
		topic:    "test.commands." + uuid.NewString(),
		dlqTopic: "test.commands.dlq." + uuid.NewString(),
		brokers:  brokers,
		spans:    tracetest.NewSpanRecorder(),
	}

	var err error
	p.client, err = kgo.NewClient(kgo.SeedBrokers(brokers...))
	require.NoError(t, err)
	t.Cleanup(p.client.Close)

	admin := kadm.NewClient(p.client)
	_, err = admin.CreateTopic(t.Context(), 3, 1, nil, p.topic)
	require.NoError(t, err)
	_, err = admin.CreateTopic(t.Context(), 1, 1, nil, p.dlqTopic)
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), brokerTimeout)
		defer cancel()
		_, _ = admin.DeleteTopics(ctx, p.topic, p.dlqTopic)
	})

	return p
}

func (p pipeline) start(t *testing.T, dlqTopic string, timeout time.Duration) string {
	t.Helper()

	tracer := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(p.spans)).Tracer("test")
	meter := metricnoop.NewMeterProvider().Meter("test")
	logger := slog.New(slog.DiscardHandler)
	db := postgres.NewDB(p.pool, pgtest.Timeout)

	usecase := create.New(triprepo.New(db), idempotencyrepo.New(db), commandrepo.New(db),
		transaction.NewManager(p.pool, pgtest.Timeout), noopCounter{}, logger, time.Hour,
		func() time.Time { return time.Now().UTC().Truncate(time.Microsecond) })

	producer, err := kafka.NewProducer(p.brokers, timeout, tracer, meter)
	require.NoError(t, err)

	handler, err := tripcommands.New(usecase, producer, dlqTopic, meter, logger, time.Now)
	require.NoError(t, err)

	group := "test-" + uuid.NewString()
	consumer, err := kafka.NewConsumer(kafka.ConsumerOptions{
		Brokers:        p.brokers,
		Topic:          p.topic,
		Group:          group,
		RequestTimeout: timeout,
		Backoff:        retry.Backoff{Initial: 100 * time.Millisecond, Max: time.Second, Multiplier: 2, Jitter: 0.2},
	}, kafka.ConsumerDeps{Handler: handler.Handle, Logger: logger, Tracer: tracer, Meter: meter})
	require.NoError(t, err)

	require.NoError(t, consumer.Start(context.Background()))
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), brokerTimeout)
		defer cancel()
		require.NoError(t, consumer.Stop(ctx))
		producer.Close()
	})

	return group
}

func (p pipeline) send(t *testing.T, key, value string, headers ...kgo.RecordHeader) {
	t.Helper()

	record := &kgo.Record{Topic: p.topic, Key: []byte(key), Value: []byte(value), Headers: headers}
	require.NoError(t, p.client.ProduceSync(t.Context(), record).FirstErr())
}

func (p pipeline) sendTo(t *testing.T, partition int32, value string) {
	t.Helper()

	client, err := kgo.NewClient(kgo.SeedBrokers(p.brokers...), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	require.NoError(t, err)
	defer client.Close()

	record := &kgo.Record{Topic: p.topic, Partition: partition, Value: []byte(value)}
	require.NoError(t, client.ProduceSync(t.Context(), record).FirstErr())
}

func (p pipeline) tripsOfDriver(t *testing.T, driverID uuid.UUID) int {
	t.Helper()

	return pgtest.Count(t, p.pool, "SELECT count(*) FROM trips WHERE driver_id = $1", driverID)
}

func (p pipeline) deleteDriverTrips(t *testing.T, driverIDs ...uuid.UUID) {
	t.Helper()

	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), pgtest.Timeout)
		defer cancel()

		_, err := p.pool.Exec(ctx, "DELETE FROM trips WHERE driver_id = ANY($1)", driverIDs)
		require.NoError(t, err)
	})
}

func (p pipeline) readDLQ(t *testing.T) *kgo.Record {
	t.Helper()

	client, err := kgo.NewClient(kgo.SeedBrokers(p.brokers...), kgo.ConsumeTopics(p.dlqTopic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	require.NoError(t, err)
	defer client.Close()

	ctx, cancel := context.WithTimeout(t.Context(), waitTimeout)
	defer cancel()

	for {
		fetches := client.PollFetches(ctx)
		require.NoError(t, ctx.Err(), "no message in DLQ")

		if records := fetches.Records(); len(records) > 0 {
			return records[0]
		}
	}
}

func command(commandID, driverID uuid.UUID) string {
	return `{
		"command_id": "` + commandID.String() + `",
		"user_id": "` + uuid.NewString() + `",
		"driver_id": "` + driverID.String() + `",
		"start_point": {"latitude": 59.9398, "longitude": 30.3146},
		"end_point": {"latitude": 59.9290, "longitude": 30.3626},
		"price": 1450,
		"issued_at": "2026-08-24T12:00:00Z"
	}`
}

func TestPipeline(t *testing.T) {
	running := goleak.IgnoreCurrent()
	t.Cleanup(func() { goleak.VerifyNone(t, running) })

	p := newPipeline(t)
	driver, nextDriver := uuid.New(), uuid.New()
	p.deleteDriverTrips(t, driver, nextDriver)
	p.start(t, p.dlqTopic, brokerTimeout)

	duplicate := command(uuid.New(), driver)
	traceparent := kgo.RecordHeader{Key: "traceparent", Value: []byte("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")}

	p.send(t, driver.String(), duplicate, traceparent)
	p.send(t, driver.String(), duplicate)
	p.send(t, driver.String(), `{"broken":`)
	p.send(t, nextDriver.String(), command(uuid.New(), nextDriver))

	require.Eventually(t, func() bool { return p.tripsOfDriver(t, nextDriver) == 1 }, waitTimeout, pollInterval)

	dlq := p.readDLQ(t)
	assert.Equal(t, `{"broken":`, string(dlq.Value))
	assert.Equal(t, driver.String(), string(dlq.Key))

	headers := map[string]string{}
	for _, h := range dlq.Headers {
		headers[h.Key] = string(h.Value)
	}

	assert.Equal(t, "malformed", headers["dlq.reason"])
	assert.Equal(t, p.topic, headers["dlq.original_topic"])
	assert.NotEmpty(t, headers["dlq.error"])
	assert.NotEmpty(t, headers["dlq.original_partition"])
	assert.Equal(t, "2", headers["dlq.original_offset"])
	_, err := time.Parse(time.RFC3339, headers["dlq.occurred_at"])
	require.NoError(t, err)

	require.Eventually(t, func() bool { return p.tripsOfDriver(t, driver) == 1 }, waitTimeout, pollInterval)

	var continued bool
	for _, span := range p.spans.Ended() {
		if span.Name() == "process "+p.topic && span.SpanContext().TraceID().String() == "4bf92f3577b34da6a3ce929d0e0e4736" {
			continued = true
		}
	}

	assert.True(t, continued, "consumer span must continue the trace from message headers")
}

func TestStuckPartitionDoesNotBlockOthers(t *testing.T) {
	p := newPipeline(t)
	group := p.start(t, "missing.dlq."+uuid.NewString(), time.Second)

	p.sendTo(t, 0, "garbage")

	drivers := make([]uuid.UUID, 5)
	for i := range drivers {
		drivers[i] = uuid.New()
		p.deleteDriverTrips(t, drivers[i])
		p.sendTo(t, 1, command(uuid.New(), drivers[i]))
	}

	for _, driver := range drivers {
		require.Eventually(t, func() bool { return p.tripsOfDriver(t, driver) == 1 }, waitTimeout, pollInterval)
	}

	offsets, err := kadm.NewClient(p.client).FetchOffsets(t.Context(), group)
	require.NoError(t, err)

	_, committed := offsets.Lookup(p.topic, 0)
	assert.False(t, committed, "message that failed to reach DLQ must not be committed")

	last, ok := offsets.Lookup(p.topic, 1)
	require.True(t, ok)
	assert.Equal(t, int64(len(drivers)), last.At)
}

type noopCounter struct{}

func (noopCounter) Inc(context.Context) {}
