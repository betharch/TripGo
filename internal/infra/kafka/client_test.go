package kafka

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"

	"github.com/betharch/TripGo/internal/config"
)

const (
	waitTimeout   = 5 * time.Second
	shortTimeout  = 50 * time.Millisecond
	commandsTopic = "commands"
	eventsTopic   = "events"
	serviceGroup  = "trip-service"
)

type probe struct {
	client *Client
	tracer trace.Tracer
	spans  *tracetest.SpanRecorder
	reader *sdkmetric.ManualReader
}

func newProbe(t *testing.T, cfg config.Broker) probe {
	t.Helper()
	spans := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans))
	reader := sdkmetric.NewManualReader()
	client, err := New(cfg, tp, sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)), propagation.TraceContext{})
	require.NoError(t, err)
	t.Cleanup(func() { closeClient(t, client) })
	return probe{client: client, tracer: tp.Tracer("test"), spans: spans, reader: reader}
}

func closeClient(t *testing.T, client *Client) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	assert.NoError(t, client.Close(ctx))
}

func silentBroker(t *testing.T) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	stopped := make(chan []net.Conn, 1)
	go func() {
		var conns []net.Conn
		for {
			conn, err := lis.Accept()
			if err != nil {
				stopped <- conns
				return
			}
			conns = append(conns, conn)
		}
	}()
	t.Cleanup(func() {
		assert.NoError(t, lis.Close())
		for _, conn := range <-stopped {
			assert.NoError(t, conn.Close())
		}
	})
	return lis.Addr().String()
}

func silentConfig(t *testing.T, timeout time.Duration) config.Broker {
	t.Helper()
	return config.Broker{
		Brokers:        []string{silentBroker(t)},
		CommandsTopic:  commandsTopic,
		Group:          serviceGroup,
		RequestTimeout: timeout,
	}
}

func within(t *testing.T, call func() error) error {
	t.Helper()
	returned := make(chan error, 1)
	go func() { returned <- call() }()
	select {
	case err := <-returned:
		return err
	case <-time.After(waitTimeout):
		require.FailNow(t, "the call did not return")
		return nil
	}
}

func publishDurations(t *testing.T, reader *sdkmetric.ManualReader) []metricdata.HistogramDataPoint[float64] {
	t.Helper()
	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &rm))
	require.Len(t, rm.ScopeMetrics, 1)
	require.Len(t, rm.ScopeMetrics[0].Metrics, 1)
	m := rm.ScopeMetrics[0].Metrics[0]
	assert.Equal(t, "messaging.publish.duration", m.Name)
	assert.Equal(t, "s", m.Unit)
	histogram, ok := m.Data.(metricdata.Histogram[float64])
	require.True(t, ok)
	return histogram.DataPoints
}

func record(partition int32, offset int64) *kgo.Record {
	return &kgo.Record{Topic: commandsTopic, Partition: partition, Offset: offset}
}

const (
	traceHeader   = "traceparent"
	typeHeader    = "event_type"
	contentHeader = "content-type"
	foreignTrace  = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
)

func header(key, value string) kgo.RecordHeader {
	return kgo.RecordHeader{Key: key, Value: []byte(value)}
}

func traceparent(sc trace.SpanContext) string {
	return "00-" + sc.TraceID().String() + "-" + sc.SpanID().String() + "-01"
}

func TestProduceStopsAtItsTimeoutWhileBrokerIsSilent(t *testing.T) {
	p := newProbe(t, silentConfig(t, shortTimeout))
	ctx, parent := p.tracer.Start(t.Context(), "finish")

	err := within(t, func() error {
		return p.client.Produce(ctx, &kgo.Record{Topic: eventsTopic, Value: []byte("{}")})
	})

	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.ErrorContains(t, err, "publish to events")
	require.NoError(t, ctx.Err())

	ended := p.spans.Ended()
	require.Len(t, ended, 1)
	span := ended[0]
	assert.Equal(t, "publish events", span.Name())
	assert.Equal(t, trace.SpanKindProducer, span.SpanKind())
	assert.Equal(t, parent.SpanContext().SpanID(), span.Parent().SpanID())
	assert.Equal(t, codes.Error, span.Status().Code)
	assert.Equal(t, context.DeadlineExceeded.Error(), span.Status().Description)
	assert.ElementsMatch(t, []attribute.KeyValue{
		attribute.String("messaging.system", "kafka"),
		attribute.String("messaging.operation.name", "publish"),
		attribute.String("messaging.operation.type", "send"),
		attribute.String("messaging.destination.name", eventsTopic),
	}, span.Attributes())

	points := publishDurations(t, p.reader)
	require.Len(t, points, 1)
	assert.Equal(t, uint64(1), points[0].Count)
	assert.GreaterOrEqual(t, points[0].Sum, shortTimeout.Seconds())
	assert.Less(t, points[0].Sum, waitTimeout.Seconds())
	assert.Equal(t, attribute.NewSet(attribute.String("messaging.destination.name", eventsTopic)), points[0].Attributes)
	assert.Equal(t, []float64{0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1, 2.5, 5, 7.5, 10}, points[0].Bounds)
}

func TestProduceWritesPublishSpanContextIntoRecordHeaders(t *testing.T) {
	p := newProbe(t, silentConfig(t, shortTimeout))
	ctx, parent := p.tracer.Start(t.Context(), "finish")
	event := &kgo.Record{
		Topic: eventsTopic, Value: []byte("{}"),
		Headers: []kgo.RecordHeader{header(typeHeader, "trip.completed")},
	}

	err := within(t, func() error { return p.client.Produce(ctx, event) })

	require.ErrorIs(t, err, context.DeadlineExceeded)
	ended := p.spans.Ended()
	require.Len(t, ended, 1)
	published := ended[0].SpanContext()
	assert.Equal(t, parent.SpanContext().TraceID(), published.TraceID())
	assert.NotEqual(t, parent.SpanContext().SpanID(), published.SpanID())
	assert.Equal(t, []kgo.RecordHeader{
		header(typeHeader, "trip.completed"),
		header(traceHeader, traceparent(published)),
	}, event.Headers)
}

func TestProduceReplacesTraceContextOfForwardedRecord(t *testing.T) {
	p := newProbe(t, silentConfig(t, shortTimeout))
	forwarded := &kgo.Record{
		Topic: eventsTopic, Value: []byte("{}"),
		Headers: []kgo.RecordHeader{
			header(contentHeader, "application/json"),
			header(traceHeader, foreignTrace),
			header("dlq.reason", "internal"),
		},
	}

	err := within(t, func() error { return p.client.Produce(t.Context(), forwarded) })

	require.ErrorIs(t, err, context.DeadlineExceeded)
	ended := p.spans.Ended()
	require.Len(t, ended, 1)
	assert.NotEqual(t, foreignTrace, traceparent(ended[0].SpanContext()))
	assert.Equal(t, []kgo.RecordHeader{
		header(contentHeader, "application/json"),
		header(traceHeader, traceparent(ended[0].SpanContext())),
		header("dlq.reason", "internal"),
	}, forwarded.Headers)
}

func TestProduceWithoutValidSpanWritesNoTraceContext(t *testing.T) {
	client, err := New(silentConfig(t, shortTimeout),
		tracenoop.NewTracerProvider(), metricnoop.NewMeterProvider(), propagation.TraceContext{})
	require.NoError(t, err)
	t.Cleanup(func() { closeClient(t, client) })
	event := &kgo.Record{Topic: eventsTopic, Value: []byte("{}")}

	err = within(t, func() error { return client.Produce(t.Context(), event) })

	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Empty(t, event.Headers)
}

func TestHeaderCarrierSetAddsHeaderOnceAndThenReplacesIt(t *testing.T) {
	event := &kgo.Record{}
	carrier := headerCarrier{event}

	carrier.Set(traceHeader, "first")
	carrier.Set("tracestate", "vendor=1")
	carrier.Set(traceHeader, "second")

	assert.Equal(t, []kgo.RecordHeader{
		header(traceHeader, "second"),
		header("tracestate", "vendor=1"),
	}, event.Headers)
}

func TestHeaderCarrierReadsAndListsRecordHeaders(t *testing.T) {
	carrier := headerCarrier{&kgo.Record{Headers: []kgo.RecordHeader{
		header(contentHeader, "application/json"),
		header(traceHeader, foreignTrace),
	}}}

	assert.Equal(t, "application/json", carrier.Get(contentHeader))
	assert.Equal(t, foreignTrace, carrier.Get(traceHeader))
	assert.Empty(t, carrier.Get("Traceparent"))
	assert.Empty(t, carrier.Get("trace"))
	assert.Empty(t, carrier.Get("tracestate"))
	assert.Equal(t, []string{contentHeader, traceHeader}, carrier.Keys())
}

func TestProduceKeepsCallerCancellation(t *testing.T) {
	p := newProbe(t, silentConfig(t, time.Hour))
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	err := within(t, func() error {
		return p.client.Produce(ctx, &kgo.Record{Topic: eventsTopic, Value: []byte("{}")})
	})

	require.ErrorIs(t, err, context.Canceled)
}

func TestPollStopsWhenItsContextIsCancelled(t *testing.T) {
	p := newProbe(t, silentConfig(t, time.Hour))
	ctx, cancel := context.WithCancel(t.Context())
	polled := make(chan [][]*kgo.Record, 1)

	go cancel()
	err := within(t, func() error {
		partitions, err := p.client.Poll(ctx)
		polled <- partitions
		return err
	})

	require.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, context.Canceled.Error(), err.Error())
	assert.Empty(t, <-polled)
}

func TestCommitStopsAtItsTimeoutWhileBrokerIsSilent(t *testing.T) {
	p := newProbe(t, silentConfig(t, shortTimeout))

	err := within(t, func() error { return p.client.Commit(t.Context(), record(2, 41)) })

	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.ErrorContains(t, err, "commit commands[2] offset 41")
}

func TestLagStopsAtItsTimeoutWhileBrokerIsSilent(t *testing.T) {
	p := newProbe(t, silentConfig(t, shortTimeout))

	err := within(t, func() error {
		_, err := p.client.Lag(t.Context())
		return err
	})

	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.ErrorContains(t, err, "describe consumer group trip-service")
}

func TestCloseWithinReturnsOnceTheClientIsClosed(t *testing.T) {
	closed := false

	err := within(t, func() error {
		return closeWithin(t.Context(), func() { closed = true })
	})

	require.NoError(t, err)
	assert.True(t, closed)
}

func TestCloseWithinStopsWaitingWhenItsContextEnds(t *testing.T) {
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	ctx, cancel := context.WithTimeout(t.Context(), shortTimeout)
	defer cancel()

	err := within(t, func() error {
		return closeWithin(ctx, func() { <-release })
	})

	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Equal(t, "close broker client: context deadline exceeded", err.Error())
}

func TestRecordsOfOnePartitionStayTogetherAndInOrder(t *testing.T) {
	fetches := kgo.Fetches{
		{Topics: []kgo.FetchTopic{
			{Topic: commandsTopic, Partitions: []kgo.FetchPartition{
				{Partition: 1, Records: []*kgo.Record{record(1, 7), record(1, 8)}},
				{Partition: 0, Records: []*kgo.Record{record(0, 3)}},
				{Partition: 2},
			}},
		}},
		{Topics: []kgo.FetchTopic{
			{Topic: commandsTopic, Partitions: []kgo.FetchPartition{
				{Partition: 1, Records: []*kgo.Record{record(1, 9)}},
			}},
			{Topic: eventsTopic, Partitions: []kgo.FetchPartition{
				{Partition: 1, Records: []*kgo.Record{{Topic: eventsTopic, Partition: 1, Offset: 5}}},
			}},
		}},
	}

	got := recordsByPartition(fetches)

	assert.Equal(t, [][]*kgo.Record{
		{record(1, 7), record(1, 8), record(1, 9)},
		{record(0, 3)},
		{{Topic: eventsTopic, Partition: 1, Offset: 5}},
	}, got)
}

func TestFetchErrorKeepsEveryPartitionError(t *testing.T) {
	denied := errors.New("denied")
	sessionLost := errors.New("unable to join group session")
	fetches := append(kgo.NewErrFetch(context.Canceled),
		kgo.Fetch{Topics: []kgo.FetchTopic{
			{Topic: commandsTopic, Partitions: []kgo.FetchPartition{
				{Partition: 0, Records: []*kgo.Record{record(0, 3)}},
				{Partition: 2, Err: denied},
			}},
		}},
		kgo.Fetch{Topics: []kgo.FetchTopic{
			{Partitions: []kgo.FetchPartition{{Partition: 0, Err: sessionLost}}},
		}},
	)

	err := fetchError(fetches)

	require.ErrorIs(t, err, context.Canceled)
	require.ErrorIs(t, err, denied)
	require.ErrorIs(t, err, sessionLost)
	assert.Equal(t, "context canceled\nfetch commands[2]: denied\nunable to join group session", err.Error())
	assert.Equal(t, [][]*kgo.Record{{record(0, 3)}}, recordsByPartition(fetches))
}

func partitionLag(partition int32, lag int64) kadm.GroupMemberLag {
	return kadm.GroupMemberLag{Topic: commandsTopic, Partition: partition, Lag: lag}
}

func TestTotalLagSumsPartitions(t *testing.T) {
	group := kadm.DescribedGroupLag{Group: serviceGroup, Lag: kadm.GroupLag{
		commandsTopic: {0: partitionLag(0, 4), 1: partitionLag(1, 0), 2: partitionLag(2, 7)},
	}}

	total, err := totalLag(group)

	require.NoError(t, err)
	assert.Equal(t, int64(11), total)
}

func TestTotalLagOfUnknownGroupIsZero(t *testing.T) {
	total, err := totalLag(kadm.DescribedGroupLag{})

	require.NoError(t, err)
	assert.Zero(t, total)
}

func TestTotalLagFailsWhenGroupOrPartitionIsUnknown(t *testing.T) {
	failure := errors.New("not coordinator")
	unknown := partitionLag(1, -1)
	unknown.Err = failure
	tests := map[string]struct {
		group kadm.DescribedGroupLag
		text  string
	}{
		"group is not described": {
			group: kadm.DescribedGroupLag{Group: serviceGroup, DescribeErr: failure},
			text:  "describe consumer group trip-service: not coordinator",
		},
		"offsets are not fetched": {
			group: kadm.DescribedGroupLag{Group: serviceGroup, FetchErr: failure},
			text:  "describe consumer group trip-service: not coordinator",
		},
		"partition lag is unknown": {
			group: kadm.DescribedGroupLag{Group: serviceGroup, Lag: kadm.GroupLag{
				commandsTopic: {0: partitionLag(0, 4), 1: unknown},
			}},
			text: "lag of commands[1]: not coordinator",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			total, err := totalLag(tt.group)

			require.ErrorIs(t, err, failure)
			assert.Equal(t, tt.text, err.Error())
			assert.Zero(t, total)
		})
	}
}

func TestFetchWithoutErrorsGivesNoError(t *testing.T) {
	fetches := kgo.Fetches{{Topics: []kgo.FetchTopic{
		{Topic: commandsTopic, Partitions: []kgo.FetchPartition{{Partition: 0, Records: []*kgo.Record{record(0, 3)}}}},
	}}}

	assert.NoError(t, fetchError(fetches))
	assert.Empty(t, recordsByPartition(nil))
}
