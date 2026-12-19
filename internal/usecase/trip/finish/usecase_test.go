package finish_test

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
	"github.com/betharch/TripGo/internal/usecase/trip/finish"
)

var (
	id        = uuid.MustParse("0190f7a2-0000-7000-8000-000000000001")
	startedAt = time.Date(2026, 11, 6, 12, 0, 0, 0, time.UTC)
	now       = time.Date(2026, 11, 6, 12, 25, 0, 987654321, time.UTC)
)

type deps struct {
	repo    *MocktripRepository
	tx      *MocktxManager
	metrics *MocktripMetrics
	events  *MocktripEvents
	logs    *bytes.Buffer
	uc      *finish.Usecase
}

type txKey struct{}

func newDeps(t *testing.T) deps {
	return newDepsCommitting(t, nil)
}

func newDepsCommitting(t *testing.T, commitErr error) deps {
	ctrl := gomock.NewController(t)
	d := deps{
		repo:    NewMocktripRepository(ctrl),
		tx:      NewMocktxManager(ctrl),
		metrics: NewMocktripMetrics(ctrl),
		events:  NewMocktripEvents(ctrl),
		logs:    &bytes.Buffer{},
	}
	d.uc = finish.New(d.repo, d.tx, d.metrics, d.events,
		slog.New(slog.NewJSONHandler(d.logs, nil)), func() time.Time { return now })
	d.tx.EXPECT().Do(gomock.Any(), gomock.Any()).
		DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error {
			if err := fn(context.WithValue(ctx, txKey{}, true)); err != nil {
				return err
			}
			return commitErr
		})
	return d
}

func activeTrip() model.Trip {
	return model.Trip{ID: id, Status: trip.StatusActive, StartedAt: startedAt}
}

func (d deps) expectStored() {
	d.repo.EXPECT().GetForUpdate(gomock.Any(), id).Return(activeTrip(), nil)
	d.repo.EXPECT().Complete(gomock.Any(), gomock.Any()).Return(nil)
	d.repo.EXPECT().AddStatusChange(gomock.Any(), gomock.Any()).Return(nil)
}

func completedLog() map[string]any {
	return map[string]any{"level": "INFO", "msg": "trip completed", "trip_id": id.String()}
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

func TestFinishActiveTrip(t *testing.T) {
	d := newDeps(t)
	d.repo.EXPECT().GetForUpdate(gomock.Any(), id).Return(activeTrip(), nil)
	var completed model.Trip
	d.repo.EXPECT().Complete(gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, tr model.Trip) error { completed = tr; return nil })
	var change model.StatusChange
	d.repo.EXPECT().AddStatusChange(gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, c model.StatusChange) error { change = c; return nil })
	d.metrics.EXPECT().TripCompleted(gomock.Any())
	d.events.EXPECT().TripCompleted(gomock.Any(), gomock.Any())

	got, err := d.uc.Finish(context.Background(), id)

	require.NoError(t, err)
	finishedAt := now.Truncate(time.Microsecond)
	assert.Equal(t, trip.StatusCompleted, got.Status)
	require.NotNil(t, got.FinishedAt)
	assert.Equal(t, finishedAt, *got.FinishedAt)
	assert.Equal(t, got, completed)
	active := trip.StatusActive
	assert.Equal(t, model.StatusChange{
		TripID:    id,
		From:      &active,
		To:        trip.StatusCompleted,
		Reason:    "finished by driver",
		ChangedAt: finishedAt,
	}, change)
}

func TestFinishRecordsEventInTheSameTransaction(t *testing.T) {
	d := newDeps(t)
	d.repo.EXPECT().GetForUpdate(gomock.Any(), id).Return(activeTrip(), nil)
	d.repo.EXPECT().Complete(gomock.Any(), gomock.Any()).Return(nil)
	var recorded model.Trip
	gomock.InOrder(
		d.repo.EXPECT().AddStatusChange(gomock.Any(), gomock.Any()).Return(nil),
		d.events.EXPECT().TripCompleted(gomock.Any(), gomock.Any()).
			DoAndReturn(func(eventCtx context.Context, tr model.Trip) error {
				assert.Equal(t, true, eventCtx.Value(txKey{}), "event recorded outside the transaction")
				recorded = tr
				return nil
			}),
		d.metrics.EXPECT().TripCompleted(gomock.Any()),
	)

	got, err := d.uc.Finish(context.Background(), id)

	require.NoError(t, err)
	assert.Equal(t, trip.StatusCompleted, recorded.Status)
	assert.Equal(t, got, recorded)
	assert.Equal(t, []map[string]any{completedLog()}, logRecords(t, d.logs))
}

func TestFinishFailsWhenEventIsNotRecorded(t *testing.T) {
	d := newDeps(t)
	d.expectStored()
	recordErr := errors.New("record trip.completed: insert outbox event: connection reset")
	d.events.EXPECT().TripCompleted(gomock.Any(), gomock.Any()).Return(recordErr)

	_, err := d.uc.Finish(context.Background(), id)

	require.ErrorIs(t, err, recordErr)
	assert.Empty(t, d.logs.String())
}

func TestFinishReportsNothingWhenCommitFails(t *testing.T) {
	commitErr := errors.New("commit: connection reset")
	d := newDepsCommitting(t, commitErr)
	d.expectStored()
	d.events.EXPECT().TripCompleted(gomock.Any(), gomock.Any())

	_, err := d.uc.Finish(context.Background(), id)

	require.ErrorIs(t, err, commitErr)
	assert.Empty(t, d.logs.String())
}

func TestFinishCompletedTrip(t *testing.T) {
	d := newDeps(t)
	done := startedAt.Add(10 * time.Minute)
	d.repo.EXPECT().GetForUpdate(gomock.Any(), id).
		Return(model.Trip{ID: id, Status: trip.StatusCompleted, StartedAt: startedAt, FinishedAt: &done}, nil)

	_, err := d.uc.Finish(context.Background(), id)

	require.ErrorIs(t, err, trip.ErrTripCompleted)
}

func TestFinishMissingTrip(t *testing.T) {
	d := newDeps(t)
	d.repo.EXPECT().GetForUpdate(gomock.Any(), id).
		Return(model.Trip{}, fmt.Errorf("trip %s: %w", id, trip.ErrTripNotFound))

	_, err := d.uc.Finish(context.Background(), id)

	require.ErrorIs(t, err, trip.ErrTripNotFound)
}

func TestFinishStorageFailure(t *testing.T) {
	d := newDeps(t)
	d.repo.EXPECT().GetForUpdate(gomock.Any(), id).Return(activeTrip(), nil)
	storageErr := errors.New("complete trip: connection reset")
	d.repo.EXPECT().Complete(gomock.Any(), gomock.Any()).Return(storageErr)

	_, err := d.uc.Finish(context.Background(), id)

	require.ErrorIs(t, err, storageErr)
}

func TestFinishDoesNotRecordEventWhenStatusChangeFails(t *testing.T) {
	d := newDeps(t)
	d.repo.EXPECT().GetForUpdate(gomock.Any(), id).Return(activeTrip(), nil)
	d.repo.EXPECT().Complete(gomock.Any(), gomock.Any()).Return(nil)
	storageErr := errors.New("insert status change: connection reset")
	d.repo.EXPECT().AddStatusChange(gomock.Any(), gomock.Any()).Return(storageErr)

	_, err := d.uc.Finish(context.Background(), id)

	require.ErrorIs(t, err, storageErr)
	assert.Empty(t, d.logs.String())
}
