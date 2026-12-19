package container

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/propagation"
	tracenoop "go.opentelemetry.io/otel/trace/noop"

	"github.com/betharch/TripGo/internal/config"
	"github.com/betharch/TripGo/internal/consumer/tripcommands"
	"github.com/betharch/TripGo/internal/infra/kafka"
	"github.com/betharch/TripGo/internal/infra/telemetry"
	"github.com/betharch/TripGo/internal/model"
	"github.com/betharch/TripGo/internal/resilience/retry"
)

const commandsTopic = "commands"

var hourPause = retry.Policy{Initial: time.Hour, Max: time.Hour, Multiplier: 1}

func middle() float64 { return 0.5 }

type brokerStub struct {
	batches chan [][]*kgo.Record
	dlqErr  error
}

func (b brokerStub) Poll(ctx context.Context) ([][]*kgo.Record, error) {
	select {
	case batch := <-b.batches:
		return batch, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (brokerStub) Commit(context.Context, *kgo.Record) error { return nil }

func (b brokerStub) Produce(context.Context, *kgo.Record) error { return b.dlqErr }

type commandsStub func(ctx context.Context, commandID uuid.UUID) (bool, error)

func (s commandsStub) CreateByCommand(ctx context.Context, commandID uuid.UUID, _ model.NewTrip) (bool, error) {
	return s(ctx, commandID)
}

func newConsuming(t *testing.T, log *slog.Logger, b brokerStub, commands commandsStub) *Container {
	t.Helper()
	metrics, err := telemetry.NewMessagingMetrics(t.Context(), metricnoop.NewMeterProvider().Meter("test"))
	require.NoError(t, err)
	return &Container{
		Log: log,
		consumer: tripcommands.New(b, commands, metrics, tracenoop.NewTracerProvider().Tracer("test"),
			propagation.TraceContext{}, log, time.Now, pauseOf(hourPause, middle, time.After), "commands.dlq"),
	}
}

func commandBatch(commandID uuid.UUID) [][]*kgo.Record {
	value := `{
		"command_id": "` + commandID.String() + `",
		"user_id": "5cb72c04-7650-45c9-a79b-bcdba0631e0c",
		"driver_id": "8860b315-ec86-42eb-a17c-7c163d721ff5",
		"start_point": {"latitude": 59.9398, "longitude": 30.3146},
		"end_point": {"latitude": 59.9290, "longitude": 30.3626},
		"price": 1450
	}`
	return [][]*kgo.Record{{{Topic: commandsTopic, Value: []byte(value)}}}
}

func send[T any](t *testing.T, ch chan<- T, value T, failure string) {
	t.Helper()
	select {
	case ch <- value:
	case <-time.After(waitTimeout):
		t.Fatal(failure)
	}
}

func stopConsumer(t *testing.T, c *Container) {
	t.Helper()
	returned := make(chan struct{})
	go func() {
		defer close(returned)
		c.stopConsumer(context.Background())
	}()
	receive(t, returned, "shutdown step did not return")
}

func assertConsumerStopped(t *testing.T, c *Container, failure string) {
	t.Helper()
	select {
	case <-c.consumerDone:
	default:
		t.Fatal(failure)
	}
}

func TestStartRunsWorkersConsumerAndPublisher(t *testing.T) {
	log := slog.New(slog.DiscardHandler)
	trip := model.StaleTrip{ID: uuid.New(), DriverID: uuid.New()}
	requested := make(chan uuid.UUID, 1)
	c, ticks := newPolling(t, log, func(_ context.Context, tripID uuid.UUID) error {
		requested <- tripID
		return nil
	}, trip)
	b := brokerStub{batches: make(chan [][]*kgo.Record)}
	handled := make(chan uuid.UUID, 1)
	consuming := newConsuming(t, log, b, func(_ context.Context, commandID uuid.UUID) (bool, error) {
		handled <- commandID
		return true, nil
	})
	c.consumer = consuming.consumer
	locked := make(chan struct{}, 1)
	var outboxTicks chan<- time.Time
	c.publisher, outboxTicks = newPublishing(t, log, pendingStub{locked: locked})
	commandID := uuid.New()
	t.Cleanup(func() {
		stopConsumer(t, c)
		stopPublisher(t, c, context.Background())
		c.stopScannerAndDrainWorkers(context.Background())
	})

	c.Start(t.Context())

	tick(t, ticks, "scanner was not started")
	assert.Equal(t, trip.ID, receive(t, requested, "workers were not started"))
	send(t, b.batches, commandBatch(commandID), "consumer was not started")
	assert.Equal(t, commandID, receive(t, handled, "command was not processed"))
	tick(t, outboxTicks, "publisher was not started")
	receive(t, locked, "publisher did not poll the outbox")
}

func TestConsumerOutlivesSignalContextAndStopsOnShutdown(t *testing.T) {
	b := brokerStub{batches: make(chan [][]*kgo.Record)}
	handled := make(chan uuid.UUID, 1)
	c := newConsuming(t, slog.New(slog.DiscardHandler), b, func(_ context.Context, commandID uuid.UUID) (bool, error) {
		handled <- commandID
		return true, nil
	})
	signal, interrupt := context.WithCancel(t.Context())
	commandID := uuid.New()

	c.startConsumer(signal)
	interrupt()

	send(t, b.batches, commandBatch(commandID), "consumer stopped together with the signal context")
	assert.Equal(t, commandID, receive(t, handled, "command was not processed after the signal context ended"))

	stopConsumer(t, c)

	assertConsumerStopped(t, c, "consumer is still running after shutdown")
}

func TestStopWithinBudgetLetsCommandInFlightFinish(t *testing.T) {
	var logs bytes.Buffer
	b := brokerStub{batches: make(chan [][]*kgo.Record)}
	entered, release := make(chan struct{}), make(chan struct{})
	finishedWith := make(chan error, 1)
	c := newConsuming(t, slog.New(slog.NewJSONHandler(&logs, nil)), b,
		func(ctx context.Context, _ uuid.UUID) (bool, error) {
			close(entered)
			<-release
			finishedWith <- ctx.Err()
			return true, nil
		})
	c.startConsumer(t.Context())
	stopPolling, stopRequested := c.stopPolling, make(chan struct{})
	c.stopPolling = func() {
		stopPolling()
		close(stopRequested)
	}
	send(t, b.batches, commandBatch(uuid.New()), "consumer did not poll")
	receive(t, entered, "command was not taken")
	returned := make(chan struct{})

	go func() {
		defer close(returned)
		c.stopConsumer(t.Context())
	}()
	receive(t, stopRequested, "shutdown step did not ask the consumer to stop polling")
	close(release)
	receive(t, returned, "shutdown step did not return after the command finished")

	assertConsumerStopped(t, c, "shutdown step returned before the consumer stopped")
	require.NoError(t, receive(t, finishedWith, "command did not finish"))
	assert.NotContains(t, logs.String(), "shutdown budget exceeded")
}

func TestExpiredBudgetAbortsCommandInFlightAndWaitsForConsumer(t *testing.T) {
	var logs bytes.Buffer
	b := brokerStub{batches: make(chan [][]*kgo.Record), dlqErr: errors.New("dlq must not be written")}
	entered := make(chan struct{})
	c := newConsuming(t, slog.New(slog.NewJSONHandler(&logs, nil)), b,
		func(ctx context.Context, _ uuid.UUID) (bool, error) {
			close(entered)
			<-ctx.Done()
			return false, ctx.Err()
		})
	c.startConsumer(t.Context())
	send(t, b.batches, commandBatch(uuid.New()), "consumer did not poll")
	receive(t, entered, "command was not taken")
	expired, cancel := context.WithCancel(t.Context())
	cancel()
	returned := make(chan struct{})

	go func() {
		defer close(returned)
		c.stopConsumer(expired)
	}()
	receive(t, returned, "command in flight was not aborted")

	assertConsumerStopped(t, c, "shutdown step returned before the consumer stopped")
	assert.Contains(t, logs.String(), `"level":"ERROR"`)
	assert.Contains(t, logs.String(), "shutdown budget exceeded, cancelling command in flight")
}

func TestPauseOfGrowsWithEveryRetry(t *testing.T) {
	var requested []time.Duration
	ready := make(chan time.Time)
	pause := pauseOf(retry.Policy{Initial: time.Second, Max: time.Minute, Multiplier: 2}, middle,
		func(d time.Duration) <-chan time.Time {
			requested = append(requested, d)
			return ready
		})

	for n := range 3 {
		assert.Equal(t, (<-chan time.Time)(ready), pause(n))
	}

	assert.Equal(t, []time.Duration{time.Second, 2 * time.Second, 4 * time.Second}, requested)
}

func unreachableBroker(t *testing.T) *kafka.Client {
	t.Helper()
	broker, err := kafka.New(config.Broker{
		Brokers: []string{"127.0.0.1:1"}, CommandsTopic: commandsTopic, Group: "group", RequestTimeout: 200 * time.Millisecond,
	}, tracenoop.NewTracerProvider(), metricnoop.NewMeterProvider(), propagation.TraceContext{})
	require.NoError(t, err)
	return broker
}

func TestLagOfUnreachableBrokerIsUnknownAndLogged(t *testing.T) {
	var logs bytes.Buffer
	broker := unreachableBroker(t)
	t.Cleanup(func() { assert.NoError(t, broker.Close(context.Background())) })
	c := &Container{Log: slog.New(slog.NewJSONHandler(&logs, nil)), broker: broker}

	lag, known := c.consumerLag(t.Context())

	assert.False(t, known)
	assert.Zero(t, lag)
	assert.Contains(t, logs.String(), `"level":"WARN"`)
	assert.Contains(t, logs.String(), "consumer lag is unknown")
}

func TestBrokerCloseStopsLagObservationWhileClientIsStillOpen(t *testing.T) {
	broker := unreachableBroker(t)
	var lagBeforeClose error
	c := &Container{Log: slog.New(slog.DiscardHandler), broker: broker}
	c.stopLag = func() error {
		_, lagBeforeClose = broker.Lag(t.Context())
		return nil
	}

	c.closeBroker(t.Context())

	require.Error(t, lagBeforeClose)
	require.NotErrorIs(t, lagBeforeClose, kgo.ErrClientClosed)
	_, lagAfterClose := broker.Lag(t.Context())
	assert.ErrorIs(t, lagAfterClose, kgo.ErrClientClosed)
}

func TestLagObservationStopIsNotAwaitedBeyondBudget(t *testing.T) {
	var logs bytes.Buffer
	release := make(chan struct{})
	c := &Container{
		Log: slog.New(slog.NewJSONHandler(&logs, nil)),
		stopLag: func() error {
			<-release
			return nil
		},
	}
	t.Cleanup(func() { close(release) })
	expired, cancel := context.WithCancel(t.Context())
	cancel()
	returned := make(chan struct{})

	go func() {
		defer close(returned)
		c.stopLagObservation(expired)
	}()
	receive(t, returned, "shutdown step waited for the lag observation beyond the budget")

	assert.Contains(t, logs.String(), `"level":"WARN"`)
	assert.Contains(t, logs.String(), "consumer lag observation stop timed out")
}

func TestLagObservationStopWithinBudgetIsAwaitedAndItsFailureLogged(t *testing.T) {
	var logs bytes.Buffer
	stopped := false
	c := &Container{
		Log: slog.New(slog.NewJSONHandler(&logs, nil)),
		stopLag: func() error {
			stopped = true
			return errors.New("callback is not registered")
		},
	}

	c.stopLagObservation(t.Context())

	assert.True(t, stopped)
	assert.Contains(t, logs.String(), `"level":"WARN"`)
	assert.Contains(t, logs.String(), "consumer lag observation stop failed")
	assert.Contains(t, logs.String(), "callback is not registered")
	assert.NotContains(t, logs.String(), "timed out")
}

func TestShutdownStepIsSkippedWhenConsumerWasNotStarted(t *testing.T) {
	c := &Container{}

	assert.NotPanics(t, func() { c.stopConsumer(t.Context()) })
}
