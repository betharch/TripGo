package outbox_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/betharch/TripGo/internal/model"
	"github.com/betharch/TripGo/internal/worker/outbox"
)

const (
	batchSize   = 100
	waitTimeout = 5 * time.Second
)

var (
	first = model.OutboxEvent{
		ID: uuid.MustParse("0190f7a2-0000-7000-8000-0000000000e1"), AggregateType: "trip",
		AggregateID: uuid.MustParse("0190f7a2-0000-7000-8000-00000000000a"), EventType: "trip.completed",
		Payload: []byte(`{"n":1}`), Attempts: 2,
	}
	second = model.OutboxEvent{
		ID: uuid.MustParse("0190f7a2-0000-7000-8000-0000000000e2"), AggregateType: "trip",
		AggregateID: uuid.MustParse("0190f7a2-0000-7000-8000-00000000000b"), EventType: "trip.completed",
		Payload: []byte(`{"n":2}`),
	}
)

const (
	info    = "INFO"
	warning = "WARN"
	failure = "ERROR"
)

type txKey struct{}

func logged(level, msg string, attrs ...any) map[string]any {
	record := map[string]any{"level": level, "msg": msg}
	for i := 0; i+1 < len(attrs); i += 2 {
		record[attrs[i].(string)] = attrs[i+1]
	}
	return record
}

type harness struct {
	t         *testing.T
	events    *MockpendingEvents
	publisher *Mockpublisher
	metrics   *MockoutboxMetrics
	logs      *bytes.Buffer
	ticks     chan time.Time
	abort     context.CancelFunc
	stop      context.CancelFunc
	done      chan struct{}
}

func retryIn(attempts int) time.Duration {
	return time.Duration(attempts+1) * time.Minute
}

func start(t *testing.T) *harness {
	t.Helper()
	ctrl := gomock.NewController(t)
	h := &harness{
		t:         t,
		events:    NewMockpendingEvents(ctrl),
		publisher: NewMockpublisher(ctrl),
		metrics:   NewMockoutboxMetrics(ctrl),
		logs:      &bytes.Buffer{},
		ticks:     make(chan time.Time),
		done:      make(chan struct{}),
	}
	tx := NewMocktxManager(ctrl)
	tx.EXPECT().Do(gomock.Any(), gomock.Any()).
		DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error {
			return fn(context.WithValue(ctx, txKey{}, true))
		}).AnyTimes()
	tick := NewMockticker(ctrl)
	tick.EXPECT().C().Return(h.ticks).AnyTimes()
	tick.EXPECT().Stop()
	w := outbox.New(tx, h.events, h.publisher, h.metrics, tick,
		slog.New(slog.NewJSONHandler(h.logs, nil)), retryIn, batchSize)

	ctx, abort := context.WithCancel(t.Context())
	ticking, stop := context.WithCancel(ctx)
	h.abort, h.stop = abort, stop
	go func() {
		defer close(h.done)
		w.Run(ctx, ticking)
	}()
	t.Cleanup(func() {
		abort()
		<-h.done
	})
	return h
}

func (h *harness) tick() {
	h.t.Helper()
	select {
	case h.ticks <- time.Now():
	case <-time.After(waitTimeout):
		h.t.Fatal("publisher did not wait for the next tick")
	}
}

func (h *harness) stopped() {
	h.t.Helper()
	h.stop()
	select {
	case <-h.done:
	case <-time.After(waitTimeout):
		h.t.Fatal("publisher did not stop")
	}
}

func (h *harness) logRecords() []map[string]any {
	h.t.Helper()
	var records []map[string]any
	for line := range strings.Lines(h.logs.String()) {
		var record map[string]any
		require.NoError(h.t, json.Unmarshal([]byte(line), &record))
		delete(record, "time")
		records = append(records, record)
	}
	return records
}

func inTx() gomock.Matcher {
	return gomock.Cond(func(ctx context.Context) bool { return ctx.Value(txKey{}) == true })
}

func outsideTx() gomock.Matcher {
	return gomock.Cond(func(ctx context.Context) bool { return ctx.Value(txKey{}) == nil })
}

func startedLog() map[string]any {
	return logged(info, "outbox publisher started", "batch_size", float64(batchSize))
}

func stoppedLog() map[string]any {
	return logged(info, "outbox publisher stopped")
}

func TestTickPublishesBatchInOrderAndMarksEveryEvent(t *testing.T) {
	h := start(t)
	gomock.InOrder(
		h.events.EXPECT().LockPendingOutbox(inTx(), batchSize).Return([]model.OutboxEvent{first, second}, nil),
		h.publisher.EXPECT().Publish(inTx(), first).Return(nil),
		h.events.EXPECT().MarkOutboxPublished(inTx(), first.ID).Return(nil),
		h.metrics.EXPECT().OutboxPublished(inTx()),
		h.publisher.EXPECT().Publish(inTx(), second).Return(nil),
		h.events.EXPECT().MarkOutboxPublished(inTx(), second.ID).Return(nil),
		h.metrics.EXPECT().OutboxPublished(inTx()),
		h.events.EXPECT().OutboxBacklog(outsideTx()).Return(int64(0), time.Duration(0), nil),
		h.metrics.EXPECT().OutboxBacklog(outsideTx(), int64(0), time.Duration(0)),
	)

	h.tick()

	h.stopped()
	assert.Equal(t, []map[string]any{startedLog(), stoppedLog()}, h.logRecords())
}

func TestFailedPublishPostponesEventAndStopsBatch(t *testing.T) {
	h := start(t)
	brokerErr := errors.New("publish trip.completed: context deadline exceeded")
	gomock.InOrder(
		h.events.EXPECT().LockPendingOutbox(inTx(), batchSize).Return([]model.OutboxEvent{first, second}, nil),
		h.publisher.EXPECT().Publish(inTx(), first).Return(brokerErr),
		h.metrics.EXPECT().OutboxPublishFailed(inTx()),
		h.events.EXPECT().MarkOutboxFailed(inTx(), first.ID, brokerErr.Error(), 3*time.Minute).Return(nil),
		h.events.EXPECT().OutboxBacklog(outsideTx()).Return(int64(2), 90*time.Second, nil),
		h.metrics.EXPECT().OutboxBacklog(outsideTx(), int64(2), 90*time.Second),
	)

	h.tick()

	h.stopped()
	assert.Equal(t, []map[string]any{
		startedLog(),
		logged(warning, "outbox event publish failed, will retry",
			"event_id", first.ID.String(), "attempts", float64(3), "error", brokerErr.Error()),
		stoppedLog(),
	}, h.logRecords())
}

func TestFailedMarkEndsBatch(t *testing.T) {
	h := start(t)
	dbErr := errors.New("mark outbox event published: connection reset")
	gomock.InOrder(
		h.events.EXPECT().LockPendingOutbox(inTx(), batchSize).Return([]model.OutboxEvent{first, second}, nil),
		h.publisher.EXPECT().Publish(inTx(), first).Return(nil),
		h.events.EXPECT().MarkOutboxPublished(inTx(), first.ID).Return(dbErr),
	)

	h.tick()

	h.stopped()
	assert.Equal(t, []map[string]any{
		startedLog(),
		logged(failure, "outbox batch failed", "error", dbErr.Error()),
		stoppedLog(),
	}, h.logRecords())
}

func TestFailedBatchIsLoggedOnceAndBacklogIsNotAsked(t *testing.T) {
	h := start(t)
	dbErr := errors.New("select pending outbox events: connection reset")
	h.events.EXPECT().LockPendingOutbox(inTx(), batchSize).Return(nil, dbErr)

	h.tick()

	h.stopped()
	assert.Equal(t, []map[string]any{
		startedLog(),
		logged(failure, "outbox batch failed", "error", dbErr.Error()),
		stoppedLog(),
	}, h.logRecords())
}

func TestUnknownBacklogIsLogged(t *testing.T) {
	h := start(t)
	dbErr := errors.New("select outbox backlog: connection reset")
	gomock.InOrder(
		h.events.EXPECT().LockPendingOutbox(inTx(), batchSize).Return(nil, nil),
		h.events.EXPECT().OutboxBacklog(outsideTx()).Return(int64(0), time.Duration(0), dbErr),
	)

	h.tick()

	h.stopped()
	assert.Equal(t, []map[string]any{
		startedLog(),
		logged(warning, "outbox backlog is unknown", "error", dbErr.Error()),
		stoppedLog(),
	}, h.logRecords())
}

func TestAbortDuringPublishNeitherPostponesNorCounts(t *testing.T) {
	h := start(t)
	gomock.InOrder(
		h.events.EXPECT().LockPendingOutbox(inTx(), batchSize).Return([]model.OutboxEvent{first}, nil),
		h.publisher.EXPECT().Publish(inTx(), first).DoAndReturn(func(ctx context.Context, _ model.OutboxEvent) error {
			h.abort()
			return ctx.Err()
		}),
	)

	h.tick()

	h.stopped()
	assert.Equal(t, []map[string]any{startedLog(), stoppedLog()}, h.logRecords())
}

func TestStopLetsTickInProgressFinish(t *testing.T) {
	h := start(t)
	publishing := make(chan struct{})
	release := make(chan struct{})
	gomock.InOrder(
		h.events.EXPECT().LockPendingOutbox(inTx(), batchSize).Return([]model.OutboxEvent{first}, nil),
		h.publisher.EXPECT().Publish(inTx(), first).DoAndReturn(func(context.Context, model.OutboxEvent) error {
			close(publishing)
			<-release
			return nil
		}),
		h.events.EXPECT().MarkOutboxPublished(inTx(), first.ID).Return(nil),
		h.metrics.EXPECT().OutboxPublished(inTx()),
		h.events.EXPECT().OutboxBacklog(outsideTx()).Return(int64(0), time.Duration(0), nil),
		h.metrics.EXPECT().OutboxBacklog(outsideTx(), int64(0), time.Duration(0)),
	)

	h.tick()
	select {
	case <-publishing:
	case <-time.After(waitTimeout):
		t.Fatal("publisher did not start publishing")
	}
	h.stop()
	close(release)

	h.stopped()
}
