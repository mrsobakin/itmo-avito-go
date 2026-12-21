//go:build integration

package outbox_test

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mrsobakin/itmo-avito-go/internal/domain/trip"
	"github.com/mrsobakin/itmo-avito-go/internal/infra/postgres"
	"github.com/mrsobakin/itmo-avito-go/internal/infra/postgres/pgtest"
	"github.com/mrsobakin/itmo-avito-go/internal/infra/postgres/transaction"
	"github.com/mrsobakin/itmo-avito-go/internal/model"
	"github.com/mrsobakin/itmo-avito-go/internal/producer/tripevents"
	outboxrepo "github.com/mrsobakin/itmo-avito-go/internal/repository/outbox"
	triprepo "github.com/mrsobakin/itmo-avito-go/internal/repository/trip"
	"github.com/mrsobakin/itmo-avito-go/internal/usecase/trip/finish"
)

const eventsOfTrip = "SELECT count(*) FROM outbox_events WHERE aggregate_id = $1"

var errAbort = errors.New("abort")

type env struct {
	pool   *pgxpool.Pool
	trips  *triprepo.Repository
	outbox *outboxrepo.Repository
	tx     *transaction.Manager
}

func setup(t *testing.T) env {
	t.Helper()

	pool := pgtest.Pool(t)
	db := postgres.NewDB(pool, pgtest.Timeout)

	return env{
		pool:   pool,
		trips:  triprepo.New(db),
		outbox: outboxrepo.New(db),
		tx:     transaction.NewManager(pool, pgtest.Timeout),
	}
}

func now() time.Time {
	return time.Now().UTC().Truncate(time.Microsecond)
}

func deleteEvents(t *testing.T, pool *pgxpool.Pool, aggregateIDs ...uuid.UUID) {
	t.Helper()

	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), pgtest.Timeout)
		defer cancel()

		_, err := pool.Exec(ctx, "DELETE FROM outbox_events WHERE aggregate_id = ANY($1)", aggregateIDs)
		require.NoError(t, err)
	})
}

func (e env) activeTrip(t *testing.T) trip.Trip {
	t.Helper()

	value, err := trip.New(uuid.New(), trip.Params{UserID: uuid.New(), DriverID: uuid.New()}, now())
	require.NoError(t, err)
	pgtest.DeleteTrips(t, e.pool, value.ID)
	deleteEvents(t, e.pool, value.ID)
	require.NoError(t, e.trips.Save(t.Context(), value))

	return value
}

func event(aggregateID uuid.UUID) model.OutboxEvent {
	return model.OutboxEvent{
		ID:            uuid.New(),
		AggregateType: "trip",
		AggregateID:   aggregateID,
		EventType:     "trip.completed",
		Payload:       []byte(`{"n":1}`),
		Headers:       map[string]string{"event_type": "trip.completed"},
	}
}

func (e env) claim(t *testing.T, aggregateIDs ...uuid.UUID) []uuid.UUID {
	t.Helper()

	var ids []uuid.UUID

	require.NoError(t, e.tx.Do(t.Context(), func(ctx context.Context) error {
		events, err := e.outbox.ClaimPending(ctx, 1000)
		ids = own(events, aggregateIDs)

		return err
	}))

	return ids
}

func own(events []model.OutboxEvent, aggregateIDs []uuid.UUID) []uuid.UUID {
	var ids []uuid.UUID

	for _, ev := range events {
		for _, id := range aggregateIDs {
			if ev.AggregateID == id {
				ids = append(ids, ev.ID)
			}
		}
	}

	return ids
}

func TestFinishWritesEventInSameTransaction(t *testing.T) {
	e := setup(t)
	value := e.activeTrip(t)

	usecase := finish.New(e.trips, e.tx, noopCounter{}, tripevents.New(e.outbox, now), slog.New(slog.DiscardHandler), now)

	finished, err := usecase.Finish(t.Context(), value.ID)
	require.NoError(t, err)

	var (
		eventType   string
		payloadTrip string
		published   *time.Time
	)

	require.NoError(t, e.pool.QueryRow(t.Context(),
		"SELECT event_type, payload->>'trip_id', published_at FROM outbox_events WHERE aggregate_id = $1", value.ID).
		Scan(&eventType, &payloadTrip, &published))

	assert.Equal(t, trip.StatusCompleted, finished.Status)
	assert.Equal(t, "trip.completed", eventType)
	assert.Equal(t, value.ID.String(), payloadTrip)
	assert.Nil(t, published)
}

func TestRolledBackFinishLeavesNoEvent(t *testing.T) {
	e := setup(t)
	value := e.activeTrip(t)
	events := tripevents.New(e.outbox, now)

	err := e.tx.Do(t.Context(), func(ctx context.Context) error {
		locked, err := e.trips.GetForUpdate(ctx, value.ID)
		require.NoError(t, err)
		require.NoError(t, locked.Finish(now()))
		require.NoError(t, e.trips.Update(ctx, locked))
		require.NoError(t, events.TripCompleted(ctx, locked))

		return errAbort
	})
	require.ErrorIs(t, err, errAbort)

	got, err := e.trips.Get(t.Context(), value.ID)
	require.NoError(t, err)
	assert.Equal(t, trip.StatusActive, got.Status)
	assert.Equal(t, 0, pgtest.Count(t, e.pool, eventsOfTrip, value.ID))
}

func TestFailedOutboxWriteRollsBackFinish(t *testing.T) {
	e := setup(t)
	value := e.activeTrip(t)
	duplicate := event(value.ID)
	require.NoError(t, e.outbox.Add(t.Context(), duplicate))

	usecase := finish.New(e.trips, e.tx, noopCounter{}, duplicateOutbox{e.outbox, duplicate.ID}, slog.New(slog.DiscardHandler), now)

	_, err := usecase.Finish(t.Context(), value.ID)
	require.Error(t, err)

	got, err := e.trips.Get(t.Context(), value.ID)
	require.NoError(t, err)
	assert.Equal(t, trip.StatusActive, got.Status)
	assert.Equal(t, 1, pgtest.Count(t, e.pool, eventsOfTrip, value.ID))
}

func TestClaimOnlyHeadOfEachAggregate(t *testing.T) {
	e := setup(t)
	aggregate, other := uuid.New(), uuid.New()
	deleteEvents(t, e.pool, aggregate, other)

	first, second, third := event(aggregate), event(aggregate), event(other)
	for _, ev := range []model.OutboxEvent{first, second, third} {
		require.NoError(t, e.outbox.Add(t.Context(), ev))
	}

	assert.ElementsMatch(t, []uuid.UUID{first.ID, third.ID}, e.claim(t, aggregate, other))

	require.NoError(t, e.outbox.MarkPublished(t.Context(), []uuid.UUID{first.ID, third.ID}))
	assert.Equal(t, []uuid.UUID{second.ID}, e.claim(t, aggregate, other))

	require.NoError(t, e.outbox.MarkPublished(t.Context(), []uuid.UUID{second.ID}))
	assert.Empty(t, e.claim(t, aggregate, other))
}

func TestFailedHeadBlocksAggregate(t *testing.T) {
	e := setup(t)
	aggregate := uuid.New()
	deleteEvents(t, e.pool, aggregate)

	first, second := event(aggregate), event(aggregate)
	require.NoError(t, e.outbox.Add(t.Context(), first))
	require.NoError(t, e.outbox.Add(t.Context(), second))

	require.NoError(t, e.outbox.MarkFailed(t.Context(), first.ID, "broker unavailable", time.Hour))
	assert.Empty(t, e.claim(t, aggregate))

	var (
		attempts  int
		lastError string
		inFuture  bool
	)

	require.NoError(t, e.pool.QueryRow(t.Context(),
		"SELECT attempts, last_error, next_attempt_at > now() + interval '59 minutes' FROM outbox_events WHERE id = $1",
		first.ID).Scan(&attempts, &lastError, &inFuture))
	assert.Equal(t, 1, attempts)
	assert.Equal(t, "broker unavailable", lastError)
	assert.True(t, inFuture)

	_, err := e.pool.Exec(t.Context(), "UPDATE outbox_events SET next_attempt_at = now() WHERE id = $1", first.ID)
	require.NoError(t, err)

	claimed := e.claim(t, aggregate)
	assert.Equal(t, []uuid.UUID{first.ID}, claimed)
}

func TestConcurrentClaimsSkipLockedRows(t *testing.T) {
	e := setup(t)

	aggregates := make([]uuid.UUID, 10)
	for i := range aggregates {
		aggregates[i] = uuid.New()
	}

	deleteEvents(t, e.pool, aggregates...)

	for _, id := range aggregates {
		require.NoError(t, e.outbox.Add(t.Context(), event(id)))
	}

	locked := make(chan struct{})
	release := make(chan struct{})

	var (
		first []uuid.UUID
		wg    sync.WaitGroup
	)

	wg.Go(func() {
		assert.NoError(t, e.tx.Do(t.Context(), func(ctx context.Context) error {
			events, err := e.outbox.ClaimPending(ctx, 1000)
			first = own(events, aggregates)
			close(locked)
			<-release

			return err
		}))
	})

	<-locked
	second := e.claim(t, aggregates...)
	close(release)
	wg.Wait()

	assert.Len(t, first, len(aggregates))
	assert.Empty(t, second)
}

func TestStats(t *testing.T) {
	e := setup(t)
	aggregate := uuid.New()
	deleteEvents(t, e.pool, aggregate)

	before, err := e.outbox.Stats(t.Context())
	require.NoError(t, err)

	ev := event(aggregate)
	require.NoError(t, e.outbox.Add(t.Context(), ev))

	after, err := e.outbox.Stats(t.Context())
	require.NoError(t, err)
	assert.Equal(t, before.Pending+1, after.Pending)
	require.NotNil(t, after.Oldest)

	require.NoError(t, e.outbox.MarkPublished(t.Context(), []uuid.UUID{ev.ID}))

	published, err := e.outbox.Stats(t.Context())
	require.NoError(t, err)
	assert.Equal(t, before.Pending, published.Pending)
}

type noopCounter struct{}

func (noopCounter) Inc(context.Context) {}

type duplicateOutbox struct {
	outbox *outboxrepo.Repository
	id     uuid.UUID
}

func (d duplicateOutbox) TripCompleted(ctx context.Context, value trip.Trip) error {
	ev := event(value.ID)
	ev.ID = d.id

	return d.outbox.Add(ctx, ev)
}

func TestMarkFailedSanitizesError(t *testing.T) {
	e := setup(t)
	aggregate := uuid.New()
	deleteEvents(t, e.pool, aggregate)

	ev := event(aggregate)
	require.NoError(t, e.outbox.Add(t.Context(), ev))
	require.NoError(t, e.outbox.MarkFailed(t.Context(), ev.ID, "bad\x00byte "+strings.Repeat("я", 1000), time.Minute))

	var lastError string
	require.NoError(t, e.pool.QueryRow(t.Context(), "SELECT last_error FROM outbox_events WHERE id = $1", ev.ID).
		Scan(&lastError))
	assert.True(t, strings.HasPrefix(lastError, "badbyte я"))
	assert.LessOrEqual(t, len(lastError), 1024)
}
