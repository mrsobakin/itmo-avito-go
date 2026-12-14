//go:build integration

package command_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mrsobakin/itmo-avito-go/internal/domain/trip"
	"github.com/mrsobakin/itmo-avito-go/internal/infra/postgres"
	"github.com/mrsobakin/itmo-avito-go/internal/infra/postgres/pgtest"
	"github.com/mrsobakin/itmo-avito-go/internal/infra/postgres/transaction"
	"github.com/mrsobakin/itmo-avito-go/internal/repository/command"
	triprepo "github.com/mrsobakin/itmo-avito-go/internal/repository/trip"
)

func newTrip(t *testing.T) trip.Trip {
	t.Helper()

	value, err := trip.New(uuid.New(), trip.Params{UserID: uuid.New(), DriverID: uuid.New()},
		time.Now().UTC().Truncate(time.Microsecond))
	require.NoError(t, err)

	return value
}

func TestSaveBeforeTripInOneTransaction(t *testing.T) {
	pool := pgtest.Pool(t)
	db := postgres.NewDB(pool, pgtest.Timeout)
	commands := command.New(db)
	trips := triprepo.New(db)
	tx := transaction.NewManager(pool, pgtest.Timeout)

	value := newTrip(t)
	pgtest.DeleteTrips(t, pool, value.ID)
	commandID := uuid.New()

	err := tx.Do(t.Context(), func(ctx context.Context) error {
		inserted, err := commands.Save(ctx, commandID, value.ID)
		require.NoError(t, err)
		assert.True(t, inserted)

		return trips.Save(ctx, value)
	})
	require.NoError(t, err)

	inserted, err := commands.Save(t.Context(), commandID, uuid.New())
	require.NoError(t, err)
	assert.False(t, inserted)
}

func TestSaveWithoutTripFailsOnCommit(t *testing.T) {
	pool := pgtest.Pool(t)
	commands := command.New(postgres.NewDB(pool, pgtest.Timeout))
	tx := transaction.NewManager(pool, pgtest.Timeout)
	commandID := uuid.New()

	err := tx.Do(t.Context(), func(ctx context.Context) error {
		_, err := commands.Save(ctx, commandID, uuid.New())
		return err
	})
	require.Error(t, err)

	assert.Equal(t, 0, pgtest.Count(t, pool, "SELECT count(*) FROM processed_commands WHERE command_id = $1", commandID))
}

func TestRolledBackCommandCanBeProcessedAgain(t *testing.T) {
	pool := pgtest.Pool(t)
	db := postgres.NewDB(pool, pgtest.Timeout)
	commands := command.New(db)
	trips := triprepo.New(db)
	tx := transaction.NewManager(pool, pgtest.Timeout)

	busy := newTrip(t)
	pgtest.DeleteTrips(t, pool, busy.ID)
	require.NoError(t, trips.Save(t.Context(), busy))

	conflicting := newTrip(t)
	conflicting.DriverID = busy.DriverID
	commandID := uuid.New()

	err := tx.Do(t.Context(), func(ctx context.Context) error {
		if _, err := commands.Save(ctx, commandID, conflicting.ID); err != nil {
			return err
		}

		return trips.Save(ctx, conflicting)
	})
	require.ErrorIs(t, err, trip.ErrDriverBusy)

	assert.Equal(t, 0, pgtest.Count(t, pool, "SELECT count(*) FROM processed_commands WHERE command_id = $1", commandID))
}
