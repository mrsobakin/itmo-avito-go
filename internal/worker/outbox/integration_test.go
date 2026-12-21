//go:build integration

package outbox

import (
	"context"
	"log/slog"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/mrsobakin/itmo-avito-go/internal/infra/kafka"
	"github.com/mrsobakin/itmo-avito-go/internal/infra/postgres"
	"github.com/mrsobakin/itmo-avito-go/internal/infra/postgres/pgtest"
	"github.com/mrsobakin/itmo-avito-go/internal/infra/postgres/transaction"
	"github.com/mrsobakin/itmo-avito-go/internal/infra/retry"
	outboxrepo "github.com/mrsobakin/itmo-avito-go/internal/repository/outbox"
)

const brokerTimeout = 5 * time.Second

type recorder struct {
	mu        sync.Mutex
	published []kafka.Message
}

func (r *recorder) Publish(_ context.Context, msg kafka.Message) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.published = append(r.published, msg)

	return nil
}

type itEnv struct {
	pool *pgxpool.Pool
	repo *outboxrepo.Repository
	tx   *transaction.Manager
}

func newITEnv(t *testing.T) itEnv {
	t.Helper()

	pool := pgtest.Isolated(t, "outbox_events")

	return itEnv{
		pool: pool,
		repo: outboxrepo.New(postgres.NewDB(pool, pgtest.Timeout)),
		tx:   transaction.NewManager(pool, pgtest.Timeout),
	}
}

func (e itEnv) service(t *testing.T, p producer, topic string, batch uint64) *Service {
	t.Helper()

	service, err := New(Options{
		PollInterval: time.Second,
		BatchSize:    batch,
		Topic:        topic,
		Backoff:      retry.Backoff{Initial: time.Minute, Max: time.Hour, Multiplier: 2},
	}, Deps{
		Events:   e.repo,
		Tx:       e.tx,
		Producer: p,
		Meter:    metricnoop.NewMeterProvider().Meter("test"),
		Tracer:   noop.NewTracerProvider().Tracer("test"),
		Logger:   slog.New(slog.DiscardHandler),
	})
	require.NoError(t, err)

	return service
}

func (e itEnv) pending(t *testing.T) int {
	t.Helper()

	return pgtest.Count(t, e.pool, "SELECT count(*) FROM outbox_events WHERE published_at IS NULL")
}

func brokers(t *testing.T) []string {
	t.Helper()

	value := os.Getenv("BROKER_BROKERS")
	require.NotEmpty(t, value, "BROKER_BROKERS is required for integration tests")

	return strings.Split(value, ",")
}

func TestBrokerOutageDoesNotLoseEvent(t *testing.T) {
	aggregate := uuid.New()
	e := newITEnv(t)
	topic := "test.events." + uuid.NewString()

	client, err := kgo.NewClient(kgo.SeedBrokers(brokers(t)...), kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	require.NoError(t, err)
	t.Cleanup(client.Close)

	admin := kadm.NewClient(client)
	_, err = admin.CreateTopic(t.Context(), 1, 1, nil, topic)
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), brokerTimeout)
		defer cancel()
		_, _ = admin.DeleteTopics(ctx, topic)
	})

	event := newEvent(0)
	event.AggregateID = aggregate
	require.NoError(t, e.repo.Add(t.Context(), event))

	down, err := kafka.NewProducer([]string{"127.0.0.1:1"}, time.Second,
		noop.NewTracerProvider().Tracer("test"), metricnoop.NewMeterProvider().Meter("test"))
	require.NoError(t, err)
	t.Cleanup(down.Close)

	_, failed, err := e.service(t, down, topic, 10).publishBatch(t.Context())
	require.NoError(t, err)
	assert.Equal(t, 1, failed)

	var (
		attempts  int
		lastError *string
	)

	require.NoError(t, e.pool.QueryRow(t.Context(),
		"SELECT attempts, last_error FROM outbox_events WHERE id = $1 AND published_at IS NULL", event.ID).
		Scan(&attempts, &lastError))
	assert.Equal(t, 1, attempts)
	assert.NotNil(t, lastError)

	_, err = e.pool.Exec(t.Context(), "UPDATE outbox_events SET next_attempt_at = now() WHERE id = $1", event.ID)
	require.NoError(t, err)

	up, err := kafka.NewProducer(brokers(t), brokerTimeout,
		noop.NewTracerProvider().Tracer("test"), metricnoop.NewMeterProvider().Meter("test"))
	require.NoError(t, err)
	t.Cleanup(up.Close)

	_, failed, err = e.service(t, up, topic, 10).publishBatch(t.Context())
	require.NoError(t, err)
	assert.Equal(t, 0, failed)
	assert.Equal(t, 0, e.pending(t))

	ctx, cancel := context.WithTimeout(t.Context(), brokerTimeout)
	defer cancel()

	fetches := client.PollRecords(ctx, 1)
	require.NoError(t, fetches.Err())

	records := fetches.Records()
	require.Len(t, records, 1)
	assert.Equal(t, aggregate.String(), string(records[0].Key))
	assert.JSONEq(t, string(event.Payload), string(records[0].Value))
}

func TestParallelPublishersDoNotDuplicate(t *testing.T) {
	const (
		aggregates   = 20
		perAggregate = 3
	)

	ids := make([]uuid.UUID, aggregates)
	for i := range ids {
		ids[i] = uuid.New()
	}

	e := newITEnv(t)

	want := map[uuid.UUID][]string{}
	for range perAggregate {
		for _, aggregate := range ids {
			event := newEvent(0)
			event.AggregateID = aggregate
			require.NoError(t, e.repo.Add(t.Context(), event))
			want[aggregate] = append(want[aggregate], event.ID.String())
		}
	}

	rec := &recorder{}

	var wg sync.WaitGroup
	for range 2 {
		replica := e.service(t, rec, "test", 7)

		wg.Go(func() {
			for range 1000 {
				if e.pending(t) == 0 {
					return
				}

				_, _, err := replica.publishBatch(t.Context())
				assert.NoError(t, err)
			}
		})
	}

	wg.Wait()

	got := map[uuid.UUID][]string{}
	for _, msg := range rec.published {
		id, _ := msg.Header("event_id")
		aggregate := uuid.MustParse(string(msg.Key))
		got[aggregate] = append(got[aggregate], id)
	}

	assert.Len(t, rec.published, aggregates*perAggregate)
	assert.Equal(t, want, got)
}
