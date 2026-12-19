package container

import (
	"bytes"
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metricnoop "go.opentelemetry.io/otel/metric/noop"

	"github.com/betharch/TripGo/internal/infra/telemetry"
	"github.com/betharch/TripGo/internal/model"
	"github.com/betharch/TripGo/internal/worker/outbox"
)

type pendingStub struct {
	locked chan<- struct{}
	hold   func(ctx context.Context)
}

func (s pendingStub) LockPendingOutbox(ctx context.Context, _ int) ([]model.OutboxEvent, error) {
	s.locked <- struct{}{}
	if s.hold != nil {
		s.hold(ctx)
	}
	return nil, ctx.Err()
}

func (pendingStub) MarkOutboxPublished(context.Context, uuid.UUID) error { return nil }

func (pendingStub) MarkOutboxFailed(context.Context, uuid.UUID, string, time.Duration) error {
	return nil
}

func (pendingStub) OutboxBacklog(ctx context.Context) (int64, time.Duration, error) {
	return 0, 0, ctx.Err()
}

type txStub struct{}

func (txStub) Do(ctx context.Context, fn func(context.Context) error) error { return fn(ctx) }

type publishStub struct{}

func (publishStub) Publish(context.Context, model.OutboxEvent) error { return nil }

func newPublishing(t *testing.T, log *slog.Logger, pending pendingStub) (*outbox.Worker, chan<- time.Time) {
	t.Helper()
	metrics, err := telemetry.NewOutboxMetrics(t.Context(), metricnoop.NewMeterProvider().Meter("test"))
	require.NoError(t, err)
	ticks := make(chan time.Time)
	return outbox.New(txStub{}, pending, publishStub{}, metrics, tickerStub{ticks: ticks}, log,
		func(int) time.Duration { return 0 }, 10), ticks
}

func stopPublisher(t *testing.T, c *Container, ctx context.Context) {
	t.Helper()
	returned := make(chan struct{})
	go func() {
		defer close(returned)
		c.stopPublisher(ctx)
	}()
	receive(t, returned, "shutdown step did not return")
	select {
	case <-c.publisherDone:
	default:
		t.Fatal("shutdown step returned before the publisher stopped")
	}
}

func TestPublisherOutlivesSignalContextAndStopsOnShutdown(t *testing.T) {
	locked := make(chan struct{}, 1)
	c := &Container{Log: slog.New(slog.DiscardHandler)}
	var ticks chan<- time.Time
	c.publisher, ticks = newPublishing(t, c.Log, pendingStub{locked: locked})
	signal, interrupt := context.WithCancel(t.Context())

	c.startPublisher(signal)
	interrupt()

	tick(t, ticks, "publisher stopped together with the signal context")
	receive(t, locked, "publisher did not poll after the signal context ended")
	stopPublisher(t, c, t.Context())
}

func TestExpiredBudgetAbortsOutboxBatchInFlight(t *testing.T) {
	var logs bytes.Buffer
	locked, entered := make(chan struct{}, 1), make(chan struct{})
	c := &Container{Log: slog.New(slog.NewJSONHandler(&logs, nil))}
	var ticks chan<- time.Time
	c.publisher, ticks = newPublishing(t, c.Log, pendingStub{locked: locked, hold: func(ctx context.Context) {
		close(entered)
		<-ctx.Done()
	}})
	c.startPublisher(t.Context())
	tick(t, ticks, "publisher did not wait for a tick")
	receive(t, entered, "publisher did not take the batch")
	expired, cancel := context.WithCancel(t.Context())
	cancel()

	stopPublisher(t, c, expired)

	assert.Contains(t, logs.String(), `"level":"ERROR"`)
	assert.Contains(t, logs.String(), "shutdown budget exceeded, cancelling outbox batch in flight")
}

func TestShutdownStepIsSkippedWhenPublisherWasNotStarted(t *testing.T) {
	c := &Container{}

	assert.NotPanics(t, func() { c.stopPublisher(t.Context()) })
}
