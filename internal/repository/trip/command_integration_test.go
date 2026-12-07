//go:build integration

package trip_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/betharch/TripGo/internal/domain/trip"
	"github.com/betharch/TripGo/internal/infra/postgres/transaction"
	"github.com/betharch/TripGo/internal/model"
	triprepo "github.com/betharch/TripGo/internal/repository/trip"
)

const codeForeignKeyViolation = "23503"

var errFirstFailed = errors.New("first transaction failed after saving the command")

type commandOutcome struct {
	isNew bool
	err   error
}

func saveCommandWithTrip(
	ctx context.Context,
	repo *triprepo.Repo,
	tx *transaction.Manager,
	commandID uuid.UUID,
	tr model.Trip,
) commandOutcome {
	isNew := false
	err := tx.Do(ctx, func(ctx context.Context) error {
		var err error
		isNew, err = repo.SaveCommand(ctx, commandID, tr.ID)
		if err != nil || !isNew {
			return err
		}
		return repo.Save(ctx, tr)
	})
	return commandOutcome{isNew: isNew, err: err}
}

func commandTrip(t *testing.T, commandID uuid.UUID) (uuid.UUID, bool) {
	t.Helper()
	var tripID uuid.UUID
	err := pool.QueryRow(t.Context(),
		"SELECT trip_id FROM processed_commands WHERE command_id = $1", commandID).Scan(&tripID)
	if errors.Is(err, pgx.ErrNoRows) {
		return uuid.Nil, false
	}
	require.NoError(t, err)
	return tripID, true
}

func waitForCommandInsertToBlock(t *testing.T) {
	t.Helper()
	deadline := time.After(timeout)
	for {
		var waiting int
		require.NoError(t, pool.QueryRow(t.Context(), `SELECT count(*) FROM pg_stat_activity
			WHERE datname = current_database() AND wait_event_type = 'Lock'
			  AND query LIKE 'INSERT INTO processed_commands%'`).Scan(&waiting))
		if waiting > 0 {
			return
		}
		select {
		case <-deadline:
			t.Fatal("the second insert of the command did not wait for the first transaction")
		default:
		}
	}
}

func TestCommandIsSavedBeforeItsTripAndOnlyOnce(t *testing.T) {
	repo := triprepo.New(pool, timeout)
	tx := transaction.NewManager(pool, timeout)
	commandID := uuid.New()
	first, second := newTrip(t, uuid.New()), newTrip(t, uuid.New())

	got := saveCommandWithTrip(t.Context(), repo, tx, commandID, first)
	require.NoError(t, got.err)
	require.True(t, got.isNew)

	repeated := saveCommandWithTrip(t.Context(), repo, tx, commandID, second)

	require.NoError(t, repeated.err)
	assert.False(t, repeated.isNew)
	tripID, saved := commandTrip(t, commandID)
	require.True(t, saved)
	assert.Equal(t, first.ID, tripID)
	_, err := repo.Get(t.Context(), second.ID)
	require.ErrorIs(t, err, trip.ErrTripNotFound)
}

func TestCommandWithoutTripFailsOnCommit(t *testing.T) {
	repo := triprepo.New(pool, timeout)
	tx := transaction.NewManager(pool, timeout)
	commandID := uuid.New()

	err := tx.Do(t.Context(), func(ctx context.Context) error {
		isNew, err := repo.SaveCommand(ctx, commandID, uuid.New())
		assert.True(t, isNew)
		return err
	})

	var pgErr *pgconn.PgError
	require.ErrorAs(t, err, &pgErr)
	assert.Equal(t, codeForeignKeyViolation, pgErr.Code)
	assert.Equal(t, "processed_commands_trip_id_fkey", pgErr.ConstraintName)
	_, saved := commandTrip(t, commandID)
	assert.False(t, saved)
}

func TestSaveCommandKeepsCauseOfFailure(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	isNew, err := triprepo.New(pool, timeout).SaveCommand(ctx, uuid.New(), uuid.New())

	require.ErrorIs(t, err, context.Canceled)
	assert.ErrorContains(t, err, "insert command: ")
	assert.False(t, isNew)
}

func TestBusyDriverRollsBackCommand(t *testing.T) {
	repo := triprepo.New(pool, timeout)
	tx := transaction.NewManager(pool, timeout)
	commandID := uuid.New()
	driverID := uuid.New()
	require.NoError(t, repo.Save(t.Context(), newTrip(t, driverID)))

	got := saveCommandWithTrip(t.Context(), repo, tx, commandID, newTrip(t, driverID))

	require.ErrorIs(t, got.err, trip.ErrDriverBusy)
	_, saved := commandTrip(t, commandID)
	assert.False(t, saved)
}

func TestRepeatedCommandWaitsForOutcomeOfFirstTransaction(t *testing.T) {
	tests := map[string]struct {
		firstErr    error
		secondIsNew bool
	}{
		"first commits and second is a repeat": {firstErr: nil, secondIsNew: false},
		"first rolls back and second is new":   {firstErr: errFirstFailed, secondIsNew: true},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			repo := triprepo.New(pool, timeout)
			tx := transaction.NewManager(pool, timeout)
			commandID := uuid.New()
			first, second := newTrip(t, uuid.New()), newTrip(t, uuid.New())
			outcome := make(chan commandOutcome, 1)

			err := tx.Do(t.Context(), func(ctx context.Context) error {
				isNew, err := repo.SaveCommand(ctx, commandID, first.ID)
				if err != nil {
					return err
				}
				assert.True(t, isNew)
				go func() {
					outcome <- saveCommandWithTrip(t.Context(), repo, tx, commandID, second)
				}()
				waitForCommandInsertToBlock(t)
				if tc.firstErr != nil {
					return tc.firstErr
				}
				return repo.Save(ctx, first)
			})
			require.ErrorIs(t, err, tc.firstErr)

			var got commandOutcome
			select {
			case got = <-outcome:
			case <-time.After(timeout):
				t.Fatal("the second transaction did not finish after the first one ended")
			}
			require.NoError(t, got.err)
			assert.Equal(t, tc.secondIsNew, got.isNew)
			tripID, saved := commandTrip(t, commandID)
			require.True(t, saved)
			if tc.secondIsNew {
				assert.Equal(t, second.ID, tripID)
			} else {
				assert.Equal(t, first.ID, tripID)
			}
		})
	}
}
