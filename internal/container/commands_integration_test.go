//go:build integration

package container

import (
	"context"
	"log/slog"
	"os"
	"strconv"
	"strings"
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
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/betharch/TripGo/internal/config"
	"github.com/betharch/TripGo/internal/consumer/tripcommands"
	"github.com/betharch/TripGo/internal/infra/kafka"
	"github.com/betharch/TripGo/internal/infra/postgres/transaction"
	"github.com/betharch/TripGo/internal/infra/telemetry"
	triprepo "github.com/betharch/TripGo/internal/repository/trip"
	"github.com/betharch/TripGo/internal/resilience/retry"
	"github.com/betharch/TripGo/internal/usecase/trip/create"
)

const liveTimeout = 30 * time.Second

type liveConsumer struct {
	c        *Container
	pool     *pgxpool.Pool
	admin    *kadm.Client
	producer *kgo.Client
	tracer   trace.Tracer
	spans    *tracetest.SpanRecorder
	brokers  []string
	commands string
	dlq      string
	group    string
}

func requireEnv(t *testing.T, name string) string {
	t.Helper()
	value := os.Getenv(name)
	require.NotEmpty(t, value, name+" is not set: run tripgoctl environment start and make migrate")
	return value
}

func startLiveConsumer(t *testing.T) liveConsumer {
	t.Helper()
	brokers := strings.Split(requireEnv(t, "BROKER_BROKERS"), ",")
	pool, err := pgxpool.New(t.Context(), requireEnv(t, "DATABASE_URL"))
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	producer, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	require.NoError(t, err)
	admin := kadm.NewClient(producer)
	t.Cleanup(admin.Close)

	spans := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans))
	l := liveConsumer{
		pool: pool, admin: admin, producer: producer, brokers: brokers,
		tracer: tp.Tracer("test"), spans: spans,
		commands: "test.commands." + uuid.NewString(),
		dlq:      "test.dlq." + uuid.NewString(),
		group:    "test-" + uuid.NewString(),
	}
	ctx, cancel := context.WithTimeout(t.Context(), liveTimeout)
	defer cancel()
	_, err = admin.CreateTopic(ctx, 3, 1, nil, l.commands)
	require.NoError(t, err)
	_, err = admin.CreateTopic(ctx, 1, 1, nil, l.dlq)
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), liveTimeout)
		defer cancel()
		for _, topic := range []string{l.commands, l.dlq} {
			_, err := admin.DeleteTopic(ctx, topic)
			assert.NoError(t, err)
		}
	})

	log := slog.New(slog.DiscardHandler)
	meter := metricnoop.NewMeterProvider().Meter("test")
	tripMetrics, err := telemetry.NewTripMetrics(t.Context(), meter)
	require.NoError(t, err)
	messagingMetrics, err := telemetry.NewMessagingMetrics(t.Context(), meter)
	require.NoError(t, err)
	broker, err := kafka.New(config.Broker{
		Brokers: brokers, CommandsTopic: l.commands, DLQTopic: l.dlq, Group: l.group, RequestTimeout: liveTimeout,
	}, tp, metricnoop.NewMeterProvider(), propagation.TraceContext{})
	require.NoError(t, err)
	createTrip := create.New(triprepo.New(pool, liveTimeout), transaction.NewManager(pool, liveTimeout),
		tripMetrics, log, time.Now)
	l.c = &Container{
		Log: log, broker: broker,
		consumer: tripcommands.New(broker, createTrip, messagingMetrics,
			l.tracer, propagation.TraceContext{}, log, time.Now,
			pauseOf(retry.Policy{Initial: liveTimeout, Max: liveTimeout, Multiplier: 1}, middle, time.After), l.dlq),
	}
	l.c.startConsumer(t.Context())
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), liveTimeout)
		defer cancel()
		l.c.stopConsumer(ctx)
		assert.NoError(t, broker.Close(ctx))
	})
	return l
}

func (l liveConsumer) newDriver(t *testing.T) uuid.UUID {
	t.Helper()
	driverID := uuid.New()
	t.Cleanup(func() {
		_, err := l.pool.Exec(context.Background(), "DELETE FROM trips WHERE driver_id = $1", driverID)
		assert.NoError(t, err)
	})
	return driverID
}

func (l liveConsumer) publish(t *testing.T, driverID uuid.UUID, value string) *kgo.Record {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), liveTimeout)
	defer cancel()
	record := &kgo.Record{
		Topic: l.commands, Key: []byte(driverID.String()), Value: []byte(value),
		Headers: []kgo.RecordHeader{{Key: "content-type", Value: []byte("application/json")}},
	}
	require.NoError(t, l.producer.ProduceSync(ctx, record).FirstErr())
	return record
}

func (l liveConsumer) publishTraced(t *testing.T, driverID uuid.UUID, value string) (*kgo.Record, trace.SpanContext) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), liveTimeout)
	defer cancel()
	ctx, request := l.tracer.Start(ctx, "request")
	defer request.End()
	record := &kgo.Record{Topic: l.commands, Key: []byte(driverID.String()), Value: []byte(value)}
	require.NoError(t, l.c.broker.Produce(ctx, record))
	return record, request.SpanContext()
}

func (l liveConsumer) endedSpan(t *testing.T, name string) sdktrace.ReadOnlySpan {
	t.Helper()
	deadline := time.After(liveTimeout)
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		for _, span := range l.spans.Ended() {
			if span.Name() == name {
				return span
			}
		}
		select {
		case <-tick.C:
		case <-deadline:
			t.Fatalf("span %q did not end", name)
		}
	}
}

func traceparentOf(sc trace.SpanContext) string {
	return "00-" + sc.TraceID().String() + "-" + sc.SpanID().String() + "-01"
}

func (l liveConsumer) awaitCommitted(t *testing.T, last *kgo.Record) {
	t.Helper()
	deadline := time.After(liveTimeout)
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
	for {
		offsets, err := l.admin.FetchOffsets(t.Context(), l.group)
		require.NoError(t, err)
		if committed, ok := offsets.Lookup(last.Topic, last.Partition); ok && committed.At > last.Offset {
			return
		}
		select {
		case <-tick.C:
		case <-deadline:
			t.Fatal("consumer did not commit the last published command")
		}
	}
}

func (l liveConsumer) lag(t *testing.T) int64 {
	t.Helper()
	messages, err := l.c.broker.Lag(t.Context())
	require.NoError(t, err)
	return messages
}

func (l liveConsumer) tripsOf(t *testing.T, driverID uuid.UUID) []uuid.UUID {
	t.Helper()
	return l.ids(t, "SELECT id FROM trips WHERE driver_id = $1", driverID)
}

func (l liveConsumer) tripsOfCommand(t *testing.T, commandID uuid.UUID) []uuid.UUID {
	t.Helper()
	return l.ids(t, "SELECT trip_id FROM processed_commands WHERE command_id = $1", commandID)
}

func (l liveConsumer) ids(t *testing.T, query string, arg uuid.UUID) []uuid.UUID {
	t.Helper()
	rows, err := l.pool.Query(t.Context(), query, arg)
	require.NoError(t, err)
	defer rows.Close()
	var ids []uuid.UUID
	for rows.Next() {
		var id uuid.UUID
		require.NoError(t, rows.Scan(&id))
		ids = append(ids, id)
	}
	require.NoError(t, rows.Err())
	return ids
}

func (l liveConsumer) dlqSize(t *testing.T) int64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), liveTimeout)
	defer cancel()
	listed, err := l.admin.ListEndOffsets(ctx, l.dlq)
	require.NoError(t, err)
	require.NoError(t, listed.Error())
	var size int64
	listed.Each(func(o kadm.ListedOffset) { size += o.Offset })
	return size
}

func (l liveConsumer) deadLetters(t *testing.T, count int) []*kgo.Record {
	t.Helper()
	reader, err := kgo.NewClient(kgo.SeedBrokers(l.brokers...),
		kgo.ConsumeTopics(l.dlq), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	require.NoError(t, err)
	defer reader.Close()
	ctx, cancel := context.WithTimeout(t.Context(), liveTimeout)
	defer cancel()
	var records []*kgo.Record
	for len(records) < count {
		fetches := reader.PollFetches(ctx)
		require.NoError(t, fetches.Err())
		records = append(records, fetches.Records()...)
	}
	return records
}

func liveCommand(commandID, driverID uuid.UUID) string {
	return `{"command_id": "` + commandID.String() + `", "user_id": "5cb72c04-7650-45c9-a79b-bcdba0631e0c", ` +
		`"driver_id": "` + driverID.String() + `", ` +
		`"start_point": {"latitude": 59.9398, "longitude": 30.3146}, ` +
		`"end_point": {"latitude": 59.9290, "longitude": 30.3626}, ` +
		`"price": 1450, "issued_at": "2026-12-07T10:00:00Z"}`
}

func headerValues(r *kgo.Record) map[string]string {
	values := make(map[string]string, len(r.Headers))
	for _, h := range r.Headers {
		values[h.Key] = string(h.Value)
	}
	return values
}

func TestCommandFromTopicCreatesTripExactlyOnce(t *testing.T) {
	l := startLiveConsumer(t)
	commandID, driverID := uuid.New(), l.newDriver(t)
	command := liveCommand(commandID, driverID)

	l.publish(t, driverID, command)
	repeated := l.publish(t, driverID, command)
	l.awaitCommitted(t, repeated)

	trips := l.tripsOf(t, driverID)
	require.Len(t, trips, 1)
	assert.Equal(t, trips, l.tripsOfCommand(t, commandID))
	assert.Zero(t, l.dlqSize(t))
	assert.Zero(t, l.lag(t))
}

func TestUnprocessedCommandsGoToDLQAndDoNotBlockPartition(t *testing.T) {
	l := startLiveConsumer(t)
	driverID := l.newDriver(t)
	firstID, busyID := uuid.New(), uuid.New()

	broken := l.publish(t, driverID, `{"command_id": "3a7c1e55`)
	l.publish(t, driverID, liveCommand(firstID, driverID))
	busy := l.publish(t, driverID, liveCommand(busyID, driverID))
	l.awaitCommitted(t, busy)

	trips := l.tripsOf(t, driverID)
	require.Len(t, trips, 1)
	assert.Equal(t, trips, l.tripsOfCommand(t, firstID))
	assert.Empty(t, l.tripsOfCommand(t, busyID))
	assert.Zero(t, l.lag(t))

	require.Equal(t, int64(2), l.dlqSize(t))
	dead := l.deadLetters(t, 2)
	var dlqContexts []string
	for _, span := range l.spans.Ended() {
		if span.Name() == "publish "+l.dlq {
			dlqContexts = append(dlqContexts, traceparentOf(span.SpanContext()))
		}
	}
	require.Len(t, dlqContexts, 2)
	for i, tc := range []struct {
		original *kgo.Record
		reason   string
	}{
		{original: broken, reason: "invalid_json"},
		{original: busy, reason: "driver_busy"},
	} {
		headers := headerValues(dead[i])
		assert.Equal(t, tc.original.Key, dead[i].Key)
		assert.Equal(t, tc.original.Value, dead[i].Value)
		assert.Len(t, dead[i].Headers, 8)
		assert.Len(t, headers, 8)
		assert.Contains(t, dlqContexts, headers["traceparent"])
		assert.Equal(t, "application/json", headers["content-type"])
		assert.Equal(t, tc.reason, headers["dlq.reason"])
		assert.NotEmpty(t, headers["dlq.error"])
		assert.Equal(t, l.commands, headers["dlq.original_topic"])
		assert.Equal(t, strconv.FormatInt(int64(tc.original.Partition), 10), headers["dlq.original_partition"])
		assert.Equal(t, strconv.FormatInt(tc.original.Offset, 10), headers["dlq.original_offset"])
		occurredAt, err := time.Parse(time.RFC3339Nano, headers["dlq.occurred_at"])
		require.NoError(t, err)
		assert.WithinDuration(t, time.Now(), occurredAt, liveTimeout)
	}
	assert.NotEqual(t, headerValues(dead[0])["traceparent"], headerValues(dead[1])["traceparent"])
}

func TestCommandPublishedByServiceIsProcessedInPublisherTrace(t *testing.T) {
	l := startLiveConsumer(t)
	commandID, driverID := uuid.New(), l.newDriver(t)

	command, request := l.publishTraced(t, driverID, liveCommand(commandID, driverID))
	l.awaitCommitted(t, command)

	require.Len(t, l.tripsOfCommand(t, commandID), 1)
	publish, process := l.endedSpan(t, "publish "+l.commands), l.endedSpan(t, "process "+l.commands)
	assert.Equal(t, request.SpanID(), publish.Parent().SpanID())
	assert.Equal(t, traceparentOf(publish.SpanContext()), headerValues(command)["traceparent"])
	assert.Equal(t, request.TraceID(), process.SpanContext().TraceID())
	assert.Equal(t, publish.SpanContext().SpanID(), process.Parent().SpanID())
	assert.True(t, process.Parent().IsRemote())
}

func TestDeadLetterOfTracedCommandCarriesOneTraceContextOfSameTrace(t *testing.T) {
	l := startLiveConsumer(t)
	driverID := l.newDriver(t)

	broken, request := l.publishTraced(t, driverID, `{"command_id": "3a7c1e55`)
	l.awaitCommitted(t, broken)

	dead := l.deadLetters(t, 1)[0]
	process, toDLQ := l.endedSpan(t, "process "+l.commands), l.endedSpan(t, "publish "+l.dlq)
	assert.Equal(t, request.TraceID(), toDLQ.SpanContext().TraceID())
	assert.Equal(t, process.SpanContext().SpanID(), toDLQ.Parent().SpanID())
	headers := headerValues(dead)
	assert.Len(t, dead.Headers, 7)
	assert.Len(t, headers, 7)
	assert.Equal(t, traceparentOf(toDLQ.SpanContext()), headers["traceparent"])
	assert.NotEqual(t, headerValues(broken)["traceparent"], headers["traceparent"])
	assert.Equal(t, "invalid_json", headers["dlq.reason"])
}
