package container

import (
	"context"
	"log/slog"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/betharch/TripGo/internal/config"
	"github.com/betharch/TripGo/internal/gateway/push"
	pushv1 "github.com/betharch/TripGo/internal/generated/push/v1"
	"github.com/betharch/TripGo/internal/infra/telemetry"
)

type sendPush func(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error)

type pushServerStub struct {
	pushv1.UnimplementedPushServiceServer
	send sendPush
}

func (s pushServerStub) SendPush(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
	return s.send(ctx, req)
}

type countingListener struct {
	net.Listener
	accepted atomic.Int32
}

func (l *countingListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err == nil {
		l.accepted.Add(1)
	}
	return conn, err
}

func servePush(t *testing.T, send sendPush) *countingListener {
	t.Helper()
	tcp, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	lis := &countingListener{Listener: tcp}
	srv := grpc.NewServer()
	pushv1.RegisterPushServiceServer(srv, pushServerStub{send: send})
	served := make(chan error, 1)
	go func() { served <- srv.Serve(lis) }()
	t.Cleanup(func() {
		srv.Stop()
		assert.NoError(t, receive(t, served, "push service stub did not stop"))
	})
	return lis
}

func singleAttemptGateway(t *testing.T, conn *grpc.ClientConn) *push.Gateway {
	t.Helper()
	metrics, err := telemetry.NewResilienceMetrics(t.Context(), metricnoop.NewMeterProvider().Meter("test"), pushOperation)
	require.NoError(t, err)
	return newPushGateway(conn, config.Push{
		RequestTimeout: waitTimeout,
		Retry:          config.Retry{MaxAttempts: 1, Initial: time.Millisecond, Max: time.Millisecond, Multiplier: 1},
		RateLimit:      config.RateLimit{RPS: 1000, Burst: 1000},
		Breaker:        config.Breaker{FailureThreshold: 1000, OpenTimeout: time.Hour, SuccessThreshold: 1},
	}, metrics, slog.New(slog.DiscardHandler))
}

func TestPushConnCarriesConcurrentCallsOverOneConnection(t *testing.T) {
	const calls = 8
	arrived := make(chan struct{}, calls)
	release := make(chan struct{})
	lis := servePush(t, func(ctx context.Context, _ *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
		arrived <- struct{}{}
		select {
		case <-release:
		case <-ctx.Done():
		}
		return &pushv1.SendPushResponse{}, nil
	})
	conn, err := newPushConn(lis.Addr().String(), tracenoop.NewTracerProvider().Tracer("test"),
		propagation.TraceContext{}, metricnoop.NewMeterProvider().Meter("test"))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, conn.Close()) })
	gateway := singleAttemptGateway(t, conn)
	results := make(chan error, calls)

	for range calls {
		go func() { results <- gateway.RequestPosition(t.Context(), uuid.New(), uuid.New()) }()
	}
	for range calls {
		receive(t, arrived, "call did not reach push service")
	}
	close(release)

	for range calls {
		require.NoError(t, receive(t, results, "call was not answered"))
	}
	assert.Equal(t, int32(1), lis.accepted.Load())
}

func TestPushConnPropagatesTraceAndRecordsEveryCode(t *testing.T) {
	answers := []struct {
		trip uuid.UUID
		code codes.Code
	}{
		{trip: uuid.New(), code: codes.OK},
		{trip: uuid.New(), code: codes.Unavailable},
		{trip: uuid.New(), code: codes.DeadlineExceeded},
		{trip: uuid.New(), code: codes.ResourceExhausted},
	}
	codeFor := make(map[string]codes.Code, len(answers))
	for _, answer := range answers {
		codeFor[answer.trip.String()] = answer.code
	}
	traceparents := make(chan string, len(answers))
	lis := servePush(t, func(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
		incoming, _ := metadata.FromIncomingContext(ctx)
		traceparents <- strings.Join(incoming.Get("traceparent"), ",")
		if code := codeFor[req.GetData()["trip_id"]]; code != codes.OK {
			return nil, status.Error(code, "stub answer")
		}
		return &pushv1.SendPushResponse{}, nil
	})
	recorder := tracetest.NewSpanRecorder()
	tracer := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder)).Tracer("test")
	reader := sdkmetric.NewManualReader()
	conn, err := newPushConn(lis.Addr().String(), tracer, propagation.TraceContext{},
		sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("test"))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, conn.Close()) })
	gateway := singleAttemptGateway(t, conn)

	ctx, parent := tracer.Start(t.Context(), "positions.request")
	for _, answer := range answers {
		err := gateway.RequestPosition(ctx, answer.trip, uuid.New())
		assert.Equal(t, answer.code, status.Code(err))
	}
	parent.End()

	spans := recorder.Ended()
	require.Len(t, spans, len(answers)+1)
	for _, span := range spans[:len(answers)] {
		assert.Equal(t, trace.SpanKindClient, span.SpanKind())
		assert.Equal(t, "tripgo.push.v1.PushService/SendPush", span.Name())
		assert.Equal(t, parent.SpanContext().SpanID(), span.Parent().SpanID())
		assert.Equal(t,
			"00-"+span.SpanContext().TraceID().String()+"-"+span.SpanContext().SpanID().String()+"-01",
			receive(t, traceparents, "push service did not get the trace context"))
	}

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &rm))
	require.Len(t, rm.ScopeMetrics, 1)
	require.Len(t, rm.ScopeMetrics[0].Metrics, 1)
	assert.Equal(t, "rpc.client.duration", rm.ScopeMetrics[0].Metrics[0].Name)
	histogram, ok := rm.ScopeMetrics[0].Metrics[0].Data.(metricdata.Histogram[float64])
	require.True(t, ok)
	recorded := make(map[int64]uint64, len(answers))
	for _, point := range histogram.DataPoints {
		method, _ := point.Attributes.Value("rpc.method")
		assert.Equal(t, "tripgo.push.v1.PushService/SendPush", method.AsString())
		code, _ := point.Attributes.Value("rpc.grpc.status_code")
		recorded[code.AsInt64()] = point.Count
	}
	assert.Equal(t, map[int64]uint64{0: 1, 4: 1, 8: 1, 14: 1}, recorded)
}
