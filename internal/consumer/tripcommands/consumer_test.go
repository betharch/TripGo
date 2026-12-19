package tripcommands_test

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
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/goleak"
	"go.uber.org/mock/gomock"

	"github.com/betharch/TripGo/internal/consumer/tripcommands"
	"github.com/betharch/TripGo/internal/domain/trip"
	"github.com/betharch/TripGo/internal/model"
)

const (
	commandsTopic = "trip.commands.test"
	dlqTopic      = "trip.commands.test.dlq"
	waitTimeout   = 3 * time.Second
	pauseBuffer   = 8

	userID   = "5cb72c04-7650-45c9-a79b-bcdba0631e0c"
	driverID = "8860b315-ec86-42eb-a17c-7c163d721ff5"

	invalidJSON = "invalid_json"
	validation  = "validation"

	publisherTraceID = "0af7651916cd43dd8448eb211c80319c"
	publisherSpanID  = "b7ad6b7169203331"
	publisherContext = "00-" + publisherTraceID + "-" + publisherSpanID + "-01"
)

var now = time.Date(2026, 12, 7, 13, 30, 0, 250_000_000, time.FixedZone("MSK", 3*60*60))

type consumerKey struct{}

type polled struct {
	partitions [][]*kgo.Record
	err        error
}

type harness struct {
	t       *testing.T
	broker  *Mockbroker
	trips   *Mockusecase
	metrics *MockcommandMetrics
	logs    *bytes.Buffer
	spans   *tracetest.SpanRecorder
	polls   chan polled
	abort   context.CancelFunc
	stop    context.CancelFunc
	done    chan struct{}
	pauses  chan time.Time
	paused  chan int
}

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func start(t *testing.T) *harness {
	t.Helper()
	ctrl := gomock.NewController(t)
	h := &harness{
		t:       t,
		broker:  NewMockbroker(ctrl),
		trips:   NewMockusecase(ctrl),
		metrics: NewMockcommandMetrics(ctrl),
		logs:    &bytes.Buffer{},
		spans:   tracetest.NewSpanRecorder(),
		polls:   make(chan polled),
		done:    make(chan struct{}),
		pauses:  make(chan time.Time, pauseBuffer),
		paused:  make(chan int, pauseBuffer),
	}
	h.broker.EXPECT().Poll(gomock.Any()).DoAndReturn(func(ctx context.Context) ([][]*kgo.Record, error) {
		select {
		case p := <-h.polls:
			return p.partitions, p.err
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}).AnyTimes()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(h.spans))
	consumer := tripcommands.New(h.broker, h.trips, h.metrics, tp.Tracer("test"), propagation.TraceContext{},
		slog.New(slog.NewJSONHandler(h.logs, nil)), func() time.Time { return now }, h.pause, dlqTopic)

	ctx, abort := context.WithCancel(context.WithValue(t.Context(), consumerKey{}, "consumer"))
	polling, stop := context.WithCancel(ctx)
	h.abort, h.stop = abort, stop
	go func() {
		defer close(h.done)
		consumer.Run(ctx, polling)
	}()
	t.Cleanup(func() {
		abort()
		close(h.pauses)
		<-h.done
	})
	return h
}

func (h *harness) deliver(p polled) {
	h.t.Helper()
	select {
	case h.polls <- p:
	case <-h.done:
	case <-time.After(waitTimeout):
		h.t.Fatal("consumer did not poll for the next batch")
	}
}

func (h *harness) handle(partitions ...[]*kgo.Record) {
	h.t.Helper()
	h.deliver(polled{partitions: partitions})
	h.deliver(polled{})
}

func (h *harness) result() {
	h.t.Helper()
	select {
	case <-h.done:
	case <-time.After(waitTimeout):
		h.t.Fatal("consumer did not stop")
	}
}

func (h *harness) stopped() {
	h.t.Helper()
	h.stop()
	h.result()
}

func (h *harness) pause(retry int) <-chan time.Time {
	h.paused <- retry
	return h.pauses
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

func await[T any](t *testing.T, signal <-chan T, what string) {
	t.Helper()
	select {
	case <-signal:
	case <-time.After(waitTimeout):
		t.Fatal("timed out waiting until " + what)
	}
}

func inConsumer() gomock.Matcher {
	return gomock.Cond(func(ctx context.Context) bool {
		return ctx.Value(consumerKey{}) == "consumer" && ctx.Err() == nil &&
			trace.SpanContextFromContext(ctx).IsValid()
	})
}

func record(partition int32, offset int64, value string) *kgo.Record {
	return &kgo.Record{
		Topic:     commandsTopic,
		Partition: partition,
		Offset:    offset,
		Key:       []byte(driverID),
		Value:     []byte(value),
		Headers:   []kgo.RecordHeader{{Key: "content-type", Value: []byte("application/json")}},
	}
}

func commandJSON(commandID uuid.UUID) string {
	return `{
		"command_id": "` + commandID.String() + `",
		"user_id": "` + userID + `",
		"driver_id": "` + driverID + `",
		"start_point": {"latitude": 59.9398, "longitude": 30.3146},
		"end_point": {"latitude": 59.9290, "longitude": 30.3626},
		"price": 1450,
		"issued_at": "2026-08-24T12:00:00Z"
	}`
}

func command(partition int32, offset int64) (uuid.UUID, *kgo.Record) {
	commandID := uuid.New()
	return commandID, record(partition, offset, commandJSON(commandID))
}

func setTraceContext(r *kgo.Record, traceparent string) {
	r.Headers = append(r.Headers, kgo.RecordHeader{Key: "traceparent", Value: []byte(traceparent)})
}

func newTrip() model.NewTrip {
	return model.NewTrip{
		UserID:   uuid.MustParse(userID),
		DriverID: uuid.MustParse(driverID),
		Start:    model.Point{Latitude: 59.9398, Longitude: 30.3146},
		End:      model.Point{Latitude: 59.9290, Longitude: 30.3626},
		Price:    1450,
	}
}

func (h *harness) created(commandID uuid.UUID, r *kgo.Record) []any {
	return []any{
		h.trips.EXPECT().CreateByCommand(inConsumer(), commandID, newTrip()).Return(true, nil),
		h.metrics.EXPECT().CommandProcessed(inConsumer()),
		h.broker.EXPECT().Commit(inConsumer(), r).Return(nil),
	}
}

func (h *harness) expectCreated(commandID uuid.UUID, r *kgo.Record) {
	gomock.InOrder(h.created(commandID, r)...)
}

func headers(r *kgo.Record) [][2]string {
	values := make([][2]string, 0, len(r.Headers))
	for _, h := range r.Headers {
		values = append(values, [2]string{h.Key, string(h.Value)})
	}
	return values
}

func dlqHeaders(reason, cause, partition, offset string) [][2]string {
	return [][2]string{
		{"content-type", "application/json"},
		{"dlq.reason", reason},
		{"dlq.error", cause},
		{"dlq.original_topic", commandsTopic},
		{"dlq.original_partition", partition},
		{"dlq.original_offset", offset},
		{"dlq.occurred_at", "2026-12-07T10:30:00.25Z"},
	}
}

func logLine(level, msg string) map[string]any {
	return map[string]any{"level": level, "msg": msg}
}

func info(msg string) map[string]any {
	return logLine("INFO", msg)
}

func warn(msg, cause string) map[string]any {
	return with(logLine("WARN", msg), "error", cause)
}

func failure(msg, cause string) map[string]any {
	return with(logLine("ERROR", msg), "error", cause)
}

func with(line map[string]any, key string, value any) map[string]any {
	line[key] = value
	return line
}

func at(partition, offset float64, line map[string]any) map[string]any {
	return with(with(line, "partition", partition), "offset", offset)
}

func started() map[string]any {
	return info("command consumer started")
}

func stoppedLog() map[string]any {
	return info("command consumer stopped")
}

func TestValidCommandCreatesTripThenCommitsOffset(t *testing.T) {
	h := start(t)
	commandID, r := command(2, 41)
	h.expectCreated(commandID, r)

	h.handle([]*kgo.Record{r})

	h.stopped()
	assert.Equal(t, []map[string]any{started(), stoppedLog()}, h.logRecords())
	spans := h.spans.Ended()
	require.Len(t, spans, 1)
	assert.Equal(t, "process "+commandsTopic, spans[0].Name())
	assert.Equal(t, trace.SpanKindConsumer, spans[0].SpanKind())
	assert.False(t, spans[0].Parent().IsValid())
	assert.Equal(t, codes.Unset, spans[0].Status().Code)
	assert.ElementsMatch(t, []attribute.KeyValue{
		attribute.String("messaging.system", "kafka"),
		attribute.String("messaging.operation.name", "process"),
		attribute.String("messaging.operation.type", "process"),
		attribute.String("messaging.destination.name", commandsTopic),
		attribute.String("messaging.destination.partition.id", "2"),
		attribute.Int("messaging.kafka.offset", 41),
	}, spans[0].Attributes())
}

func TestRepeatedCommandIsSkippedAndCommitted(t *testing.T) {
	h := start(t)
	commandID, r := command(1, 7)
	gomock.InOrder(
		h.trips.EXPECT().CreateByCommand(inConsumer(), commandID, newTrip()).Return(false, nil),
		h.metrics.EXPECT().CommandDuplicate(inConsumer()),
		h.broker.EXPECT().Commit(inConsumer(), r).Return(nil),
	)

	h.handle([]*kgo.Record{r})

	h.stopped()
	assert.Equal(t, []map[string]any{
		started(),
		with(at(1, 7, info("repeated command skipped")), "command_id", commandID.String()),
		stoppedLog(),
	}, h.logRecords())
	spans := h.spans.Ended()
	require.Len(t, spans, 1)
	assert.Equal(t, codes.Unset, spans[0].Status().Code)
}

func TestBrokenCommandGoesToDLQAndDoesNotBlockNextOne(t *testing.T) {
	h := start(t)
	broken := record(0, 7, `{"command_id": "3a7c1e55`)
	broken.Headers = append(make([]kgo.RecordHeader, 0, 8), broken.Headers...)
	commandID, next := command(0, 8)
	var dead *kgo.Record
	gomock.InOrder(append([]any{
		h.broker.EXPECT().Produce(inConsumer(), gomock.Any()).
			DoAndReturn(func(_ context.Context, r *kgo.Record) error { dead = r; return nil }),
		h.metrics.EXPECT().CommandDeadLettered(inConsumer()),
		h.broker.EXPECT().Commit(inConsumer(), broken).Return(nil),
	}, h.created(commandID, next)...)...)

	h.handle([]*kgo.Record{broken, next})

	h.stopped()
	cause := "command is not a JSON object: unexpected end of JSON input"
	require.NotNil(t, dead)
	assert.Equal(t, dlqTopic, dead.Topic)
	assert.Equal(t, broken.Key, dead.Key)
	assert.Equal(t, broken.Value, dead.Value)
	assert.Equal(t, dlqHeaders(invalidJSON, cause, "0", "7"), headers(dead))
	assert.Len(t, broken.Headers, 1)
	assert.Equal(t, kgo.RecordHeader{}, broken.Headers[:2][1])
	assert.Equal(t, []map[string]any{
		started(),
		with(at(0, 7, failure("command sent to dlq", cause)), "reason", invalidJSON),
		stoppedLog(),
	}, h.logRecords())
	spans := h.spans.Ended()
	require.Len(t, spans, 2)
	assert.Equal(t, codes.Error, spans[0].Status().Code)
	assert.Equal(t, cause, spans[0].Status().Description)
	assert.Equal(t, codes.Unset, spans[1].Status().Code)
}

func TestUnprocessedCommandCarriesItsReasonToDLQ(t *testing.T) {
	commandID := uuid.MustParse("3a7c1e55-2f90-4b6d-9a11-6d4e0f2b8c73")
	valid := commandJSON(commandID)
	without := func(field string) string {
		var fields map[string]any
		require.NoError(t, json.Unmarshal([]byte(valid), &fields))
		delete(fields, field)
		body, err := json.Marshal(fields)
		require.NoError(t, err)
		return string(body)
	}
	replacing := func(old, replacement string) string {
		require.Contains(t, valid, old)
		return strings.Replace(valid, old, replacement, 1)
	}
	busy := fmt.Errorf("%w: %w", trip.ErrDriverBusy, errors.New("duplicate key"))
	outOfRange := &trip.ValidationError{Field: "start_point.latitude", Reason: "must be between -90 and 90"}
	storage := errors.New("insert command: connection reset")

	tests := map[string]struct {
		body       string
		usecaseErr error
		reason     string
		cause      string
	}{
		"empty value": {
			body: "", reason: invalidJSON,
			cause: "command is not a JSON object: unexpected end of JSON input",
		},
		"not json": {
			body: "create a trip, please", reason: invalidJSON,
			cause: "command is not a JSON object: invalid character 'c' looking for beginning of value",
		},
		"array instead of object": {
			body: "[1, 2]", reason: invalidJSON,
			cause: "command is not a JSON object: " +
				"json: cannot unmarshal array into Go value of type tripcommands.command",
		},
		"text after the object": {
			body: valid + " trailing", reason: invalidJSON,
			cause: "command is not a JSON object: invalid character 't' after top-level value",
		},
		"null": {body: "null", reason: validation, cause: "command_id is required"},
		"no command_id": {
			body: without("command_id"), reason: validation, cause: "command_id is required",
		},
		"command_id is not canonical": {
			body:   replacing(commandID.String(), "{"+commandID.String()+"}"),
			reason: validation,
			cause:  "command_id must be a UUID in the form xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx",
		},
		"no user_id":   {body: without("user_id"), reason: validation, cause: "user_id is required"},
		"no driver_id": {body: without("driver_id"), reason: validation, cause: "driver_id is required"},
		"driver_id is not a uuid": {
			body: replacing(driverID, "driver-17"), reason: validation,
			cause: "driver_id must be a UUID in the form xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx",
		},
		"no start_point": {
			body: without("start_point"), reason: validation, cause: "start_point is required",
		},
		"no latitude": {
			body: replacing(`"latitude": 59.9398, `, ""), reason: validation,
			cause: "start_point.latitude is required",
		},
		"no longitude": {
			body: replacing(`, "longitude": 30.3626`, ""), reason: validation,
			cause: "end_point.longitude is required",
		},
		"no end_point": {
			body: without("end_point"), reason: validation, cause: "end_point is required",
		},
		"no price": {body: without("price"), reason: validation, cause: "price is required"},
		"price is a string": {
			body: replacing("1450", `"1450"`), reason: validation, cause: "price has invalid type",
		},
		"usecase rejects the value": {
			body: valid, usecaseErr: outOfRange, reason: validation,
			cause: "start_point.latitude must be between -90 and 90",
		},
		"driver is busy": {
			body: valid, usecaseErr: busy, reason: "driver_busy",
			cause: "driver already has an active trip: duplicate key",
		},
		"storage failure": {
			body: valid, usecaseErr: storage, reason: "internal",
			cause: "insert command: connection reset",
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			h := start(t)
			r := record(1, 12, tc.body)
			if tc.usecaseErr != nil {
				h.trips.EXPECT().CreateByCommand(inConsumer(), commandID, newTrip()).Return(false, tc.usecaseErr)
			}
			var dead *kgo.Record
			gomock.InOrder(
				h.broker.EXPECT().Produce(inConsumer(), gomock.Any()).
					DoAndReturn(func(_ context.Context, r *kgo.Record) error { dead = r; return nil }),
				h.metrics.EXPECT().CommandDeadLettered(inConsumer()),
				h.broker.EXPECT().Commit(inConsumer(), r).Return(nil),
			)

			h.handle([]*kgo.Record{r})

			h.stopped()
			require.NotNil(t, dead)
			assert.Equal(t, []byte(tc.body), dead.Value)
			assert.Equal(t, dlqHeaders(tc.reason, tc.cause, "1", "12"), headers(dead))
		})
	}
}

func TestCommandFieldsOutsideContractAreIgnored(t *testing.T) {
	h := start(t)
	commandID := uuid.New()
	r := record(0, 3, `{
		"command_id": "`+commandID.String()+`",
		"user_id": "`+userID+`",
		"driver_id": "`+driverID+`",
		"start_point": {"latitude": 59.9398, "longitude": 30.3146, "accuracy": 5},
		"end_point": {"latitude": 59.9290, "longitude": 30.3626},
		"price": 1450,
		"issued_at": 1756036800,
		"promo_code": "WINTER"
	}`)
	h.expectCreated(commandID, r)

	h.handle([]*kgo.Record{r})

	h.stopped()
}

func TestFailedDLQWriteIsRepeatedAfterPauseUntilBrokerAcknowledgesIt(t *testing.T) {
	h := start(t)
	broken := record(1, 9, "not json")
	afterID, afterBroken := command(1, 10)
	timedOut := fmt.Errorf("publish to %s: %w", dlqTopic, context.DeadlineExceeded)
	refused := errors.New("publish to trip.commands.test.dlq: INVALID_TOPIC_EXCEPTION")
	var attempts []*kgo.Record
	attempt := func(result error) any {
		return h.broker.EXPECT().Produce(inConsumer(), gomock.Any()).
			DoAndReturn(func(_ context.Context, r *kgo.Record) error {
				attempts = append(attempts, r)
				return result
			})
	}
	gomock.InOrder(append([]any{
		attempt(timedOut),
		attempt(refused),
		attempt(nil),
		h.metrics.EXPECT().CommandDeadLettered(inConsumer()),
		h.broker.EXPECT().Commit(inConsumer(), broken).Return(nil),
	}, h.created(afterID, afterBroken)...)...)
	h.pauses <- now
	h.pauses <- now

	h.handle([]*kgo.Record{broken, afterBroken})

	h.stopped()
	cause := "command is not a JSON object: invalid character 'o' in literal null (expecting 'u')"
	require.Len(t, attempts, 3)
	for _, dead := range attempts {
		assert.Equal(t, dlqTopic, dead.Topic)
		assert.Equal(t, dlqHeaders(invalidJSON, cause, "1", "9"), headers(dead))
	}
	assert.NotSame(t, attempts[0], attempts[1])
	assert.NotSame(t, attempts[1], attempts[2])
	require.Len(t, h.paused, 2)
	assert.Equal(t, 0, <-h.paused)
	assert.Equal(t, 1, <-h.paused)
	assert.Equal(t, []map[string]any{
		started(),
		at(1, 9, warn("command dlq publish failed", timedOut.Error())),
		at(1, 9, warn("command dlq publish failed", refused.Error())),
		with(at(1, 9, failure("command sent to dlq", cause)), "reason", invalidJSON),
		stoppedLog(),
	}, h.logRecords())
}

func TestStopDuringPauseBeforeNextDLQWriteLeavesCommandUncommitted(t *testing.T) {
	h := start(t)
	broken := record(1, 9, "not json")
	_, afterBroken := command(1, 10)
	brokerErr := fmt.Errorf("publish to %s: %w", dlqTopic, context.DeadlineExceeded)
	h.broker.EXPECT().Produce(inConsumer(), gomock.Any()).Return(brokerErr)

	h.deliver(polled{partitions: [][]*kgo.Record{{broken, afterBroken}}})
	await(t, h.paused, "the consumer pauses after the failed dlq write")
	h.stop()

	h.result()
	assert.Equal(t, []map[string]any{
		started(),
		at(1, 9, warn("command dlq publish failed", brokerErr.Error())),
		stoppedLog(),
	}, h.logRecords())
}

func TestAbortDuringDLQWriteNeitherRepeatsNorCommits(t *testing.T) {
	h := start(t)
	broken := record(0, 5, "not json")
	_, afterBroken := command(0, 6)
	h.broker.EXPECT().Produce(inConsumer(), gomock.Any()).
		DoAndReturn(func(ctx context.Context, _ *kgo.Record) error {
			h.abort()
			return fmt.Errorf("publish to %s: %w", dlqTopic, ctx.Err())
		})

	h.deliver(polled{partitions: [][]*kgo.Record{{broken, afterBroken}}})

	h.result()
	assert.Empty(t, h.paused)
	assert.Equal(t, []map[string]any{started(), stoppedLog()}, h.logRecords())
}

func TestAbortedProcessingIsNeitherDeadLetteredNorCommitted(t *testing.T) {
	h := start(t)
	commandID, r := command(0, 5)
	_, next := command(0, 6)
	entered := make(chan struct{})
	h.trips.EXPECT().CreateByCommand(inConsumer(), commandID, newTrip()).
		DoAndReturn(func(ctx context.Context, _ uuid.UUID, _ model.NewTrip) (bool, error) {
			close(entered)
			<-ctx.Done()
			return false, fmt.Errorf("insert command: %w", ctx.Err())
		})

	h.deliver(polled{partitions: [][]*kgo.Record{{r, next}}})
	await(t, entered, "the command is being processed")
	h.abort()

	h.result()
	assert.Equal(t, []map[string]any{started(), stoppedLog()}, h.logRecords())
}

func TestStopFinishesCurrentCommandAndLeavesRestOfBatch(t *testing.T) {
	h := start(t)
	commandID, current := command(0, 5)
	_, next := command(0, 6)
	entered, release := make(chan struct{}), make(chan struct{})
	gomock.InOrder(
		h.trips.EXPECT().CreateByCommand(inConsumer(), commandID, newTrip()).
			DoAndReturn(func(context.Context, uuid.UUID, model.NewTrip) (bool, error) {
				close(entered)
				<-release
				return true, nil
			}),
		h.metrics.EXPECT().CommandProcessed(inConsumer()),
		h.broker.EXPECT().Commit(inConsumer(), current).Return(nil),
	)

	h.deliver(polled{partitions: [][]*kgo.Record{{current, next}}})
	await(t, entered, "the command is being processed")
	h.stop()
	close(release)

	h.result()
}

func TestPartitionsAreHandledIndependentlyEachInOrder(t *testing.T) {
	h := start(t)
	firstA, a1 := command(0, 1)
	secondA, a2 := command(0, 2)
	firstB, b1 := command(1, 1)
	secondB, b2 := command(1, 2)
	otherPartitionDone := make(chan struct{})
	gomock.InOrder(
		h.trips.EXPECT().CreateByCommand(inConsumer(), firstA, newTrip()).
			DoAndReturn(func(context.Context, uuid.UUID, model.NewTrip) (bool, error) {
				await(t, otherPartitionDone, "the other partition is handled")
				return true, nil
			}),
		h.broker.EXPECT().Commit(inConsumer(), a1).Return(nil),
		h.trips.EXPECT().CreateByCommand(inConsumer(), secondA, newTrip()).Return(true, nil),
		h.broker.EXPECT().Commit(inConsumer(), a2).Return(nil),
	)
	gomock.InOrder(
		h.trips.EXPECT().CreateByCommand(inConsumer(), firstB, newTrip()).Return(true, nil),
		h.broker.EXPECT().Commit(inConsumer(), b1).Return(nil),
		h.trips.EXPECT().CreateByCommand(inConsumer(), secondB, newTrip()).Return(true, nil),
		h.broker.EXPECT().Commit(inConsumer(), b2).
			DoAndReturn(func(context.Context, *kgo.Record) error { close(otherPartitionDone); return nil }),
	)
	h.metrics.EXPECT().CommandProcessed(inConsumer()).Times(4)

	h.handle([]*kgo.Record{a1, a2}, []*kgo.Record{b1, b2})

	h.stopped()
}

func TestPollErrorIsLoggedAndPollingContinues(t *testing.T) {
	h := start(t)
	firstID, first := command(0, 1)
	secondID, second := command(0, 2)
	gomock.InOrder(append(h.created(firstID, first), h.created(secondID, second)...)...)
	sessionLost := errors.New("unable to join group session: broker closed the connection")
	fetchFailed := errors.New("fetch trip.commands.test[1]: not leader for partition")

	h.deliver(polled{err: sessionLost})
	h.deliver(polled{partitions: [][]*kgo.Record{{first}}, err: fetchFailed})
	h.handle([]*kgo.Record{second})

	h.stopped()
	assert.Equal(t, []map[string]any{
		started(),
		warn("command poll failed", sessionLost.Error()),
		warn("command poll failed", fetchFailed.Error()),
		stoppedLog(),
	}, h.logRecords())
}

func TestFailedCommitIsLoggedAndNextCommandIsProcessed(t *testing.T) {
	h := start(t)
	firstID, first := command(2, 30)
	secondID, second := command(2, 31)
	commitErr := errors.New("commit trip.commands.test[2] offset 30: context deadline exceeded")
	gomock.InOrder(append([]any{
		h.trips.EXPECT().CreateByCommand(inConsumer(), firstID, newTrip()).Return(true, nil),
		h.metrics.EXPECT().CommandProcessed(inConsumer()),
		h.broker.EXPECT().Commit(inConsumer(), first).Return(commitErr),
	}, h.created(secondID, second)...)...)

	h.handle([]*kgo.Record{first, second})

	h.stopped()
	assert.Equal(t, []map[string]any{
		started(),
		at(2, 30, warn("command offset commit failed", commitErr.Error())),
		stoppedLog(),
	}, h.logRecords())
}

func TestCommandWithTraceContextIsProcessedInPublisherTrace(t *testing.T) {
	h := start(t)
	commandID, r := command(1, 5)
	setTraceContext(r, publisherContext)
	var inUsecase trace.SpanContext
	gomock.InOrder(
		h.trips.EXPECT().CreateByCommand(inConsumer(), commandID, newTrip()).
			DoAndReturn(func(ctx context.Context, _ uuid.UUID, _ model.NewTrip) (bool, error) {
				inUsecase = trace.SpanContextFromContext(ctx)
				return true, nil
			}),
		h.metrics.EXPECT().CommandProcessed(inConsumer()),
		h.broker.EXPECT().Commit(inConsumer(), r).Return(nil),
	)

	h.handle([]*kgo.Record{r})

	h.stopped()
	spans := h.spans.Ended()
	require.Len(t, spans, 1)
	process := spans[0]
	assert.Equal(t, publisherTraceID, process.SpanContext().TraceID().String())
	assert.Equal(t, publisherSpanID, process.Parent().SpanID().String())
	assert.True(t, process.Parent().IsRemote())
	assert.NotEqual(t, publisherSpanID, process.SpanContext().SpanID().String())
	assert.True(t, process.SpanContext().Equal(inUsecase), "usecase runs in %v", inUsecase)
}

func TestUnprocessedCommandWithTraceContextIsDeadLetteredInPublisherTrace(t *testing.T) {
	h := start(t)
	broken := record(0, 7, `{"command_id": "3a7c1e55`)
	setTraceContext(broken, publisherContext)
	var inPublish trace.SpanContext
	var dead *kgo.Record
	gomock.InOrder(
		h.broker.EXPECT().Produce(inConsumer(), gomock.Any()).
			DoAndReturn(func(ctx context.Context, r *kgo.Record) error {
				inPublish, dead = trace.SpanContextFromContext(ctx), r
				return nil
			}),
		h.metrics.EXPECT().CommandDeadLettered(inConsumer()),
		h.broker.EXPECT().Commit(inConsumer(), broken).Return(nil),
	)

	h.handle([]*kgo.Record{broken})

	h.stopped()
	spans := h.spans.Ended()
	require.Len(t, spans, 1)
	process := spans[0]
	assert.Equal(t, publisherTraceID, process.SpanContext().TraceID().String())
	assert.Equal(t, publisherSpanID, process.Parent().SpanID().String())
	assert.True(t, process.SpanContext().Equal(inPublish), "dlq publish runs in %v", inPublish)
	require.NotNil(t, dead)
	require.Len(t, dead.Headers, 8)
	assert.Equal(t, [2]string{"traceparent", publisherContext}, headers(dead)[1])
}

func TestCommandWithBrokenTraceContextStartsItsOwnTrace(t *testing.T) {
	h := start(t)
	commandID, r := command(1, 5)
	setTraceContext(r, "00-"+publisherTraceID+"-"+publisherSpanID)
	h.expectCreated(commandID, r)

	h.handle([]*kgo.Record{r})

	h.stopped()
	spans := h.spans.Ended()
	require.Len(t, spans, 1)
	assert.False(t, spans[0].Parent().IsValid())
	assert.NotEqual(t, publisherTraceID, spans[0].SpanContext().TraceID().String())
	assert.Equal(t, codes.Unset, spans[0].Status().Code)
	assert.Equal(t, []map[string]any{started(), stoppedLog()}, h.logRecords())
}
