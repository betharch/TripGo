package create_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/betharch/TripGo/internal/domain/trip"
	"github.com/betharch/TripGo/internal/model"
	"github.com/betharch/TripGo/internal/usecase/trip/create"
)

const tripCreated = "trip created"

var commandID = uuid.MustParse("7a1e5b0c-3f4d-4e6a-9b2c-1d8f0a5c6e7b")

type txKey struct{}

type commandDeps struct {
	deps
	logs *bytes.Buffer
}

func newCommandDeps(t *testing.T) commandDeps {
	ctrl := gomock.NewController(t)
	d := commandDeps{
		deps: deps{
			repo:    NewMocktripRepository(ctrl),
			tx:      NewMocktxManager(ctrl),
			metrics: NewMocktripMetrics(ctrl),
		},
		logs: &bytes.Buffer{},
	}
	d.uc = create.New(d.repo, d.tx, d.metrics,
		slog.New(slog.NewJSONHandler(d.logs, nil)), func() time.Time { return now })
	return d
}

func (d commandDeps) expectTx(commitErr error) {
	d.tx.EXPECT().Do(outOfTx(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, fn func(context.Context) error) error {
			if err := fn(context.WithValue(ctx, txKey{}, true)); err != nil {
				return err
			}
			return commitErr
		},
	)
}

func (d commandDeps) expectSaved() {
	d.repo.EXPECT().SaveCommand(inTx(), commandID, gomock.Any()).Return(true, nil)
	d.repo.EXPECT().Save(inTx(), gomock.Any()).Return(nil)
	d.repo.EXPECT().AddStatusChange(inTx(), gomock.Any()).Return(nil)
}

func inTx() gomock.Matcher {
	return gomock.Cond(func(ctx context.Context) bool { return ctx.Value(txKey{}) != nil })
}

func outOfTx() gomock.Matcher {
	return gomock.Cond(func(ctx context.Context) bool { return ctx.Value(txKey{}) == nil })
}

func logRecords(t *testing.T, logs *bytes.Buffer) []map[string]any {
	t.Helper()
	var records []map[string]any
	for line := range strings.Lines(logs.String()) {
		var record map[string]any
		require.NoError(t, json.Unmarshal([]byte(line), &record))
		delete(record, "time")
		records = append(records, record)
	}
	return records
}

func TestCreateByCommandSavesCommandThenTripInOneTransaction(t *testing.T) {
	d := newCommandDeps(t)
	d.expectTx(nil)
	var commandTripID uuid.UUID
	var saved model.Trip
	var change model.StatusChange
	gomock.InOrder(
		d.repo.EXPECT().SaveCommand(inTx(), commandID, gomock.Any()).
			DoAndReturn(func(_ context.Context, _, tripID uuid.UUID) (bool, error) {
				commandTripID = tripID
				return true, nil
			}),
		d.repo.EXPECT().Save(inTx(), gomock.Any()).
			DoAndReturn(func(_ context.Context, tr model.Trip) error { saved = tr; return nil }),
		d.repo.EXPECT().AddStatusChange(inTx(), gomock.Any()).
			DoAndReturn(func(_ context.Context, c model.StatusChange) error { change = c; return nil }),
		d.metrics.EXPECT().TripCreated(outOfTx()),
	)

	created, err := d.uc.CreateByCommand(context.Background(), commandID, params())

	require.NoError(t, err)
	assert.True(t, created)
	assert.NotEqual(t, uuid.Nil, saved.ID)
	assert.Equal(t, saved.ID, commandTripID)
	assert.Equal(t, model.Trip{
		ID:        saved.ID,
		UserID:    params().UserID,
		DriverID:  params().DriverID,
		Start:     params().Start,
		End:       params().End,
		Price:     1450,
		Status:    trip.StatusActive,
		StartedAt: now.Truncate(time.Microsecond),
	}, saved)
	assert.Equal(t, model.StatusChange{
		TripID:    saved.ID,
		To:        trip.StatusActive,
		Reason:    tripCreated,
		ChangedAt: saved.StartedAt,
	}, change)
	assert.Equal(t, []map[string]any{
		{"level": "INFO", "msg": tripCreated, "trip_id": saved.ID.String()},
	}, logRecords(t, d.logs))
}

func TestCreateByCommandSkipsRepeatedCommand(t *testing.T) {
	d := newCommandDeps(t)
	d.expectTx(nil)
	d.repo.EXPECT().SaveCommand(inTx(), commandID, gomock.Any()).Return(false, nil)

	created, err := d.uc.CreateByCommand(context.Background(), commandID, params())

	require.NoError(t, err)
	assert.False(t, created)
	assert.Empty(t, d.logs.String())
}

func TestCreateByCommandDriverBusy(t *testing.T) {
	d := newCommandDeps(t)
	d.expectTx(nil)
	d.repo.EXPECT().SaveCommand(inTx(), commandID, gomock.Any()).Return(true, nil)
	d.repo.EXPECT().Save(inTx(), gomock.Any()).
		Return(fmt.Errorf("%w: %w", trip.ErrDriverBusy, errors.New("duplicate key")))

	created, err := d.uc.CreateByCommand(context.Background(), commandID, params())

	require.ErrorIs(t, err, trip.ErrDriverBusy)
	assert.False(t, created)
	assert.Empty(t, d.logs.String())
}

func TestCreateByCommandInvalidParamsDoesNotTouchStorage(t *testing.T) {
	d := newCommandDeps(t)
	p := params()
	p.Price = -1

	created, err := d.uc.CreateByCommand(context.Background(), commandID, p)

	var verr *trip.ValidationError
	require.ErrorAs(t, err, &verr)
	assert.Equal(t, "price", verr.Field)
	assert.False(t, created)
}

func TestCreateByCommandCommandStorageFailure(t *testing.T) {
	d := newCommandDeps(t)
	d.expectTx(nil)
	storageErr := errors.New("insert command: connection reset")
	d.repo.EXPECT().SaveCommand(inTx(), commandID, gomock.Any()).Return(false, storageErr)

	created, err := d.uc.CreateByCommand(context.Background(), commandID, params())

	require.ErrorIs(t, err, storageErr)
	assert.False(t, created)
}

func TestCreateByCommandCommitFailure(t *testing.T) {
	d := newCommandDeps(t)
	commitErr := errors.New("commit transaction: connection reset")
	d.expectTx(commitErr)
	d.expectSaved()

	created, err := d.uc.CreateByCommand(context.Background(), commandID, params())

	require.ErrorIs(t, err, commitErr)
	assert.False(t, created)
	assert.Empty(t, d.logs.String())
}
