//go:build integration

package container

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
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
	"go.opentelemetry.io/otel/propagation"
	tracenoop "go.opentelemetry.io/otel/trace/noop"

	"github.com/betharch/TripGo/internal/config"
	"github.com/betharch/TripGo/internal/domain/trip"
	"github.com/betharch/TripGo/internal/infra/kafka"
	"github.com/betharch/TripGo/internal/infra/postgres/transaction"
	"github.com/betharch/TripGo/internal/infra/telemetry"
	"github.com/betharch/TripGo/internal/model"
	"github.com/betharch/TripGo/internal/producer/tripevents"
	triprepo "github.com/betharch/TripGo/internal/repository/trip"
	"github.com/betharch/TripGo/internal/usecase/trip/finish"
	"github.com/betharch/TripGo/internal/worker/outbox"
)

const maxTicks = 10

type liveOutbox struct {
	pool    *pgxpool.Pool
	repo    *triprepo.Repo
	tx      *transaction.Manager
	brokers []string
	topic   string
	log     *slog.Logger
	metrics *telemetry.OutboxMetrics
	events  *telemetry.MessagingMetrics
}

type outboxRow struct {
	published bool
	attempts  int
	lastError string
	due       bool
}

func startLiveOutbox(t *testing.T) liveOutbox {
	t.Helper()
	brokers := strings.Split(requireEnv(t, "BROKER_BROKERS"), ",")
	pool, err := pgxpool.New(t.Context(), requireEnv(t, "DATABASE_URL"))
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	require.NoError(t, err)
	admin := kadm.NewClient(client)
	t.Cleanup(admin.Close)
	topic := "test.events." + uuid.NewString()
	ctx, cancel := context.WithTimeout(t.Context(), liveTimeout)
	defer cancel()
	_, err = admin.CreateTopic(ctx, 1, 1, nil, topic)
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), liveTimeout)
		defer cancel()
		_, err := admin.DeleteTopic(ctx, topic)
		assert.NoError(t, err)
	})

	meter := metricnoop.NewMeterProvider().Meter("test")
	outboxMetrics, err := telemetry.NewOutboxMetrics(t.Context(), meter)
	require.NoError(t, err)
	messagingMetrics, err := telemetry.NewMessagingMetrics(t.Context(), meter)
	require.NoError(t, err)
	return liveOutbox{
		pool: pool, repo: triprepo.New(pool, liveTimeout), tx: transaction.NewManager(pool, liveTimeout),
		brokers: brokers, topic: topic, log: slog.New(slog.DiscardHandler),
		metrics: outboxMetrics, events: messagingMetrics,
	}
}

func (l liveOutbox) producer(t *testing.T, client *kafka.Client) *tripevents.Producer {
	t.Helper()
	t.Cleanup(func() { assert.NoError(t, client.Close(context.Background())) })
	return tripevents.New(client, l.repo, l.events, l.topic, time.Now)
}

func (l liveOutbox) liveBroker(t *testing.T) *kafka.Client {
	t.Helper()
	client, err := kafka.New(config.Broker{
		Brokers: l.brokers, CommandsTopic: l.topic, Group: "test-" + uuid.NewString(), RequestTimeout: liveTimeout,
	}, tracenoop.NewTracerProvider(), metricnoop.NewMeterProvider(), propagation.TraceContext{})
	require.NoError(t, err)
	return client
}

func (l liveOutbox) cleanup(t *testing.T, aggregateID uuid.UUID) {
	t.Helper()
	t.Cleanup(func() {
		_, err := l.pool.Exec(context.Background(), "DELETE FROM outbox_events WHERE aggregate_id = $1", aggregateID)
		assert.NoError(t, err)
	})
}

func (l liveOutbox) save(t *testing.T, aggregateID uuid.UUID) model.OutboxEvent {
	t.Helper()
	id := uuid.New()
	e := model.OutboxEvent{
		ID: id, AggregateType: "trip", AggregateID: aggregateID, EventType: tripevents.TripCompletedType,
		Payload: []byte(fmt.Sprintf(`{"event_id": %q, "trip_id": %q}`, id, aggregateID)),
	}
	l.cleanup(t, aggregateID)
	require.NoError(t, l.repo.SaveOutboxEvent(t.Context(), e))
	return e
}

func (l liveOutbox) row(t *testing.T, id uuid.UUID) outboxRow {
	t.Helper()
	var r outboxRow
	err := l.pool.QueryRow(t.Context(), `SELECT published_at IS NOT NULL, attempts, COALESCE(last_error, ''),
		next_attempt_at <= now() FROM outbox_events WHERE id = $1`, id).
		Scan(&r.published, &r.attempts, &r.lastError, &r.due)
	require.NoError(t, err)
	return r
}

func (l liveOutbox) worker(p interface {
	Publish(ctx context.Context, e model.OutboxEvent) error
}, retryIn time.Duration,
) (*outbox.Worker, chan time.Time) {
	ticks := make(chan time.Time)
	return outbox.New(l.tx, l.repo, p, l.metrics, tickerStub{ticks: ticks}, l.log,
		func(int) time.Duration { return retryIn }, 100), ticks
}

type running struct {
	stop context.CancelFunc
	done chan struct{}
}

func run(t *testing.T, w *outbox.Worker, ticks chan<- time.Time) running {
	t.Helper()
	ticking, stop := context.WithCancel(t.Context())
	r := running{stop: stop, done: make(chan struct{})}
	go func() {
		defer close(r.done)
		w.Run(t.Context(), ticking)
	}()
	tick(t, ticks, "publisher did not wait for a tick")
	return r
}

func (r running) wait(t *testing.T) {
	t.Helper()
	r.stop()
	receive(t, r.done, "publisher did not stop")
}

func tickUntil(t *testing.T, w *outbox.Worker, ticks chan time.Time, done func() bool, failure string) {
	t.Helper()
	for range maxTicks {
		run(t, w, ticks).wait(t)
		if done() {
			return
		}
	}
	t.Fatal(failure)
}

type recordingPublisher struct {
	mu        sync.Mutex
	published []uuid.UUID
	answer    func(e model.OutboxEvent) error
}

func (p *recordingPublisher) Publish(_ context.Context, e model.OutboxEvent) error {
	err := p.answer(e)
	p.mu.Lock()
	defer p.mu.Unlock()
	if err == nil {
		p.published = append(p.published, e.ID)
	}
	return err
}

func (p *recordingPublisher) countOf(id uuid.UUID) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	n := 0
	for _, published := range p.published {
		if published == id {
			n++
		}
	}
	return n
}

func TestFinishedTripLeavesEventInOutboxInTheSameTransaction(t *testing.T) {
	l := startLiveOutbox(t)
	producer := l.producer(t, l.liveBroker(t))
	active := model.Trip{
		ID: uuid.New(), UserID: uuid.New(), DriverID: uuid.New(),
		Start: model.Point{Latitude: 59.93, Longitude: 30.31}, End: model.Point{Latitude: 59.92, Longitude: 30.36},
		Price: 1000, Status: trip.StatusActive, StartedAt: time.Now().UTC().Truncate(time.Microsecond),
	}
	require.NoError(t, l.repo.Save(t.Context(), active))
	l.cleanup(t, active.ID)
	t.Cleanup(func() {
		_, err := l.pool.Exec(context.Background(), "DELETE FROM trips WHERE id = $1", active.ID)
		assert.NoError(t, err)
	})
	tripMetrics, err := telemetry.NewTripMetrics(t.Context(), metricnoop.NewMeterProvider().Meter("test"))
	require.NoError(t, err)

	finished, err := finish.New(l.repo, l.tx, tripMetrics, producer, l.log, time.Now).Finish(t.Context(), active.ID)

	require.NoError(t, err)
	var (
		eventType string
		tripID    string
		published bool
	)
	require.NoError(t, l.pool.QueryRow(t.Context(), `SELECT event_type, payload->>'trip_id', published_at IS NOT NULL
		FROM outbox_events WHERE aggregate_id = $1`, finished.ID).Scan(&eventType, &tripID, &published))
	assert.Equal(t, tripevents.TripCompletedType, eventType)
	assert.Equal(t, finished.ID.String(), tripID)
	assert.False(t, published)

	rolledBack := active
	rolledBack.ID = uuid.New()
	l.cleanup(t, rolledBack.ID)
	finishedAt := time.Now().UTC()
	rolledBack.FinishedAt = &finishedAt
	errAfterEvent := errors.New("statement after the event failed")
	err = l.tx.Do(t.Context(), func(ctx context.Context) error {
		require.NoError(t, producer.TripCompleted(ctx, rolledBack))
		return errAfterEvent
	})
	require.ErrorIs(t, err, errAfterEvent)
	var left int
	require.NoError(t, l.pool.QueryRow(t.Context(),
		"SELECT count(*) FROM outbox_events WHERE aggregate_id = $1", rolledBack.ID).Scan(&left))
	assert.Zero(t, left)
}

func TestEventSurvivesBrokerOutageAndIsPublishedWhenBrokerIsBack(t *testing.T) {
	l := startLiveOutbox(t)
	e := l.save(t, uuid.New())

	down, downTicks := l.worker(l.producer(t, unreachableBroker(t)), 0)
	tickUntil(t, down, downTicks, func() bool { return l.row(t, e.ID).attempts > 0 },
		"publisher did not try the event")

	failed := l.row(t, e.ID)
	assert.False(t, failed.published)
	assert.Equal(t, 1, failed.attempts)
	assert.NotEmpty(t, failed.lastError)

	up, upTicks := l.worker(l.producer(t, l.liveBroker(t)), 0)
	tickUntil(t, up, upTicks, func() bool { return l.row(t, e.ID).published },
		"event was not published after the broker came back")

	reader, err := kgo.NewClient(kgo.SeedBrokers(l.brokers...),
		kgo.ConsumeTopics(l.topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	require.NoError(t, err)
	defer reader.Close()
	ctx, cancel := context.WithTimeout(t.Context(), liveTimeout)
	defer cancel()
	for {
		fetches := reader.PollFetches(ctx)
		require.NoError(t, fetches.Err())
		for _, record := range fetches.Records() {
			if headerValues(record)["event_id"] != e.ID.String() {
				continue
			}
			assert.Equal(t, e.AggregateID.String(), string(record.Key))
			assert.JSONEq(t, string(e.Payload), string(record.Value))
			assert.Equal(t, tripevents.TripCompletedType, headerValues(record)["event_type"])
			return
		}
	}
}

func TestTwoPublishersDoNotPublishOneEventTwice(t *testing.T) {
	l := startLiveOutbox(t)
	ours := []model.OutboxEvent{l.save(t, uuid.New()), l.save(t, uuid.New()), l.save(t, uuid.New())}
	holding, release := make(chan struct{}), make(chan struct{})
	letGo := sync.OnceFunc(func() { close(release) })
	t.Cleanup(letGo)
	var once sync.Once
	first := &recordingPublisher{answer: func(model.OutboxEvent) error {
		once.Do(func() {
			close(holding)
			<-release
		})
		return nil
	}}
	second := &recordingPublisher{answer: func(model.OutboxEvent) error { return nil }}
	a, aTicks := l.worker(first, 0)
	b, bTicks := l.worker(second, 0)

	runningA := run(t, a, aTicks)
	receive(t, holding, "first publisher did not take its batch")
	run(t, b, bTicks).wait(t)
	letGo()
	runningA.wait(t)

	for _, e := range ours {
		assert.Equal(t, 1, first.countOf(e.ID), "first publisher, event %s", e.ID)
		assert.Zero(t, second.countOf(e.ID), "second publisher took a locked event %s", e.ID)
		assert.True(t, l.row(t, e.ID).published)
	}
}

func TestEventWaitsForEarlierEventOfTheSameTrip(t *testing.T) {
	l := startLiveOutbox(t)
	tripID := uuid.New()
	earlier := l.save(t, tripID)
	later := l.save(t, tripID)
	failEarlierOnce := true
	p := &recordingPublisher{answer: func(e model.OutboxEvent) error {
		if e.ID == earlier.ID && failEarlierOnce {
			failEarlierOnce = false
			return errors.New("broker is down")
		}
		return nil
	}}
	w, ticks := l.worker(p, time.Hour)

	tickUntil(t, w, ticks, func() bool { return l.row(t, earlier.ID).attempts > 0 },
		"publisher did not try the earlier event")
	run(t, w, ticks).wait(t)

	assert.False(t, l.row(t, earlier.ID).due)
	assert.Zero(t, p.countOf(earlier.ID), "postponed event was sent before its next attempt")
	assert.Zero(t, p.countOf(later.ID), "later event overtook the earlier one")

	_, err := l.pool.Exec(t.Context(), "UPDATE outbox_events SET next_attempt_at = now() WHERE id = $1", earlier.ID)
	require.NoError(t, err)
	tickUntil(t, w, ticks, func() bool { return l.row(t, later.ID).published },
		"later event was not published after the earlier one")

	assert.Equal(t, 1, p.countOf(earlier.ID))
	assert.Equal(t, 1, p.countOf(later.ID))
	p.mu.Lock()
	defer p.mu.Unlock()
	var order []uuid.UUID
	for _, id := range p.published {
		if id == earlier.ID || id == later.ID {
			order = append(order, id)
		}
	}
	assert.Equal(t, []uuid.UUID{earlier.ID, later.ID}, order)
}
