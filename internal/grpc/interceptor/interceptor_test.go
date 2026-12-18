package interceptor_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/betharch/TripGo/internal/grpc/interceptor"
)

const (
	fullMethod = "/tripgo.trip.v1.TripService/GetTrip"
	method     = "tripgo.trip.v1.TripService/GetTrip"
	pushMethod = "/push.v1.PushService/SendPush"
)

var info = &grpc.UnaryServerInfo{FullMethod: fullMethod}

func returning(resp any, err error) grpc.UnaryHandler {
	return func(context.Context, any) (any, error) { return resp, err }
}

func TestRecoverTurnsPanicIntoInternal(t *testing.T) {
	var logs bytes.Buffer
	recoverer := interceptor.Recover(slog.New(slog.NewJSONHandler(&logs, nil)))

	resp, err := recoverer(context.Background(), nil, info, func(context.Context, any) (any, error) {
		panic("boom")
	})

	assert.Nil(t, resp)
	assert.Equal(t, codes.Internal, status.Code(err))
	assert.Equal(t, "Internal server error", status.Convert(err).Message())
	assert.Contains(t, logs.String(), `"msg":"panic recovered"`)
	assert.Contains(t, logs.String(), `"panic":"boom"`)
	assert.Contains(t, logs.String(), `"method":"`+method+`"`)
	assert.Contains(t, logs.String(), `"stack":"goroutine`)
}

func TestRecoverPassesResultThrough(t *testing.T) {
	var logs bytes.Buffer
	recoverer := interceptor.Recover(slog.New(slog.NewJSONHandler(&logs, nil)))
	want := status.Error(codes.NotFound, "Trip was not found")

	resp, err := recoverer(context.Background(), nil, info, returning("trip", want))

	assert.Equal(t, "trip", resp)
	assert.Equal(t, want, err)
	assert.Empty(t, logs.String())
}

func TestLoggingWritesOneRecordPerCall(t *testing.T) {
	tests := []struct {
		name      string
		err       error
		wantLevel string
		wantCode  string
	}{
		{name: "success is info", err: nil, wantLevel: "INFO", wantCode: "OK"},
		{name: "client error is info", err: status.Error(codes.NotFound, "Trip was not found"), wantLevel: "INFO", wantCode: "NotFound"},
		{name: "internal error is error", err: status.Error(codes.Internal, "Internal server error"), wantLevel: "ERROR", wantCode: "Internal"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var logs bytes.Buffer
			logging := interceptor.Logging(slog.New(slog.NewJSONHandler(&logs, nil)))

			_, err := logging(context.Background(), nil, info, returning(nil, tt.err))

			assert.Equal(t, tt.err, err)
			var record map[string]any
			require.NoError(t, json.Unmarshal(logs.Bytes(), &record))
			assert.Equal(t, tt.wantLevel, record["level"])
			assert.Equal(t, "rpc handled", record["msg"])
			assert.Equal(t, method, record["method"])
			assert.Equal(t, tt.wantCode, record["code"])
			assert.Contains(t, record, "duration_ms")
		})
	}
}

func TestOuterInterceptorSeesPanicAsInternal(t *testing.T) {
	var logs bytes.Buffer
	log := slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelError}))
	logging, recoverer := interceptor.Logging(log), interceptor.Recover(slog.New(slog.DiscardHandler))

	_, err := logging(context.Background(), nil, info, func(ctx context.Context, req any) (any, error) {
		return recoverer(ctx, req, info, func(context.Context, any) (any, error) { panic("boom") })
	})

	assert.Equal(t, codes.Internal, status.Code(err))
	assert.Contains(t, logs.String(), `"msg":"rpc handled"`)
	assert.Contains(t, logs.String(), `"code":"Internal"`)
}

func durationPoint(t *testing.T, reader *sdkmetric.ManualReader, name string) (metricdata.Metrics, metricdata.HistogramDataPoint[float64]) {
	t.Helper()
	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != name {
				continue
			}
			histogram, ok := m.Data.(metricdata.Histogram[float64])
			require.True(t, ok)
			require.Len(t, histogram.DataPoints, 1)
			return m, histogram.DataPoints[0]
		}
	}
	require.FailNow(t, "metric is not recorded", name)
	return metricdata.Metrics{}, metricdata.HistogramDataPoint[float64]{}
}

func assertCallAttributes(t *testing.T, attrs attribute.Set, wantMethod string, wantCode codes.Code) {
	t.Helper()
	assert.Equal(t, 2, attrs.Len())
	gotMethod, _ := attrs.Value("rpc.method")
	assert.Equal(t, wantMethod, gotMethod.AsString())
	gotCode, _ := attrs.Value("rpc.grpc.status_code")
	assert.Equal(t, int64(wantCode), gotCode.AsInt64())
}

func TestMetricsRecordsServerDurationByMethodAndCode(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	metrics, err := interceptor.Metrics(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("test"))
	require.NoError(t, err)
	want := status.Error(codes.NotFound, "Trip was not found")

	resp, err := metrics(context.Background(), nil, info, returning("trip", want))

	assert.Equal(t, "trip", resp)
	assert.Equal(t, want, err)
	m, point := durationPoint(t, reader, "rpc.server.duration")
	assert.Equal(t, "s", m.Unit)
	assert.Equal(t, uint64(1), point.Count)
	assertCallAttributes(t, point.Attributes, method, codes.NotFound)
}

func TestClientMetricsRecordsClientDurationByMethodAndCode(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	metrics, err := interceptor.ClientMetrics(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("test"))
	require.NoError(t, err)
	want := status.Error(codes.Unavailable, "push service is down")

	err = metrics(context.Background(), pushMethod, nil, nil, nil,
		func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error { return want })

	assert.Equal(t, want, err)
	m, point := durationPoint(t, reader, "rpc.client.duration")
	assert.Equal(t, "s", m.Unit)
	assert.Equal(t, uint64(1), point.Count)
	assertCallAttributes(t, point.Attributes, "push.v1.PushService/SendPush", codes.Unavailable)
}

func tracing() (trace.Tracer, *tracetest.SpanRecorder) {
	recorder := tracetest.NewSpanRecorder()
	return sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder)).Tracer("test"), recorder
}

func endedSpan(t *testing.T, recorder *tracetest.SpanRecorder) sdktrace.ReadOnlySpan {
	t.Helper()
	spans := recorder.Ended()
	require.Len(t, spans, 1)
	return spans[0]
}

func spanAttribute(span sdktrace.ReadOnlySpan, key attribute.Key) attribute.Value {
	attrs := attribute.NewSet(span.Attributes()...)
	value, _ := attrs.Value(key)
	return value
}

func TestTracingContinuesTraceFromMetadata(t *testing.T) {
	tracer, recorder := tracing()
	traced := interceptor.Tracing(tracer, propagation.TraceContext{})
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs(
		"traceparent", "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
	))

	var inHandler trace.SpanContext
	_, err := traced(ctx, nil, info, func(ctx context.Context, _ any) (any, error) {
		inHandler = trace.SpanContextFromContext(ctx)
		return nil, nil
	})

	require.NoError(t, err)
	span := endedSpan(t, recorder)
	assert.Equal(t, method, span.Name())
	assert.Equal(t, trace.SpanKindServer, span.SpanKind())
	assert.Equal(t, "0af7651916cd43dd8448eb211c80319c", span.SpanContext().TraceID().String())
	assert.Equal(t, "b7ad6b7169203331", span.Parent().SpanID().String())
	assert.True(t, span.Parent().IsRemote())
	assert.Equal(t, span.SpanContext().SpanID(), inHandler.SpanID())
	assert.Equal(t, otelcodes.Unset, span.Status().Code)
	assert.Len(t, span.Attributes(), 3)
	assert.Equal(t, "grpc", spanAttribute(span, "rpc.system.name").AsString())
	assert.Equal(t, method, spanAttribute(span, "rpc.method").AsString())
	assert.Equal(t, int64(codes.OK), spanAttribute(span, "rpc.grpc.status_code").AsInt64())
}

func TestTracingStartsNewTraceWithoutMetadata(t *testing.T) {
	tracer, recorder := tracing()
	traced := interceptor.Tracing(tracer, propagation.TraceContext{})

	_, err := traced(context.Background(), nil, info, returning(nil, nil))

	require.NoError(t, err)
	span := endedSpan(t, recorder)
	assert.True(t, span.SpanContext().IsValid())
	assert.False(t, span.Parent().IsValid())
}

func TestTracingMarksOnlyInternalAsError(t *testing.T) {
	tests := []struct {
		name       string
		code       codes.Code
		wantStatus otelcodes.Code
	}{
		{name: "client error is not a span error", code: codes.NotFound, wantStatus: otelcodes.Unset},
		{name: "internal error is a span error", code: codes.Internal, wantStatus: otelcodes.Error},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tracer, recorder := tracing()
			traced := interceptor.Tracing(tracer, propagation.TraceContext{})

			_, err := traced(context.Background(), nil, info, returning(nil, status.Error(tt.code, "failed")))

			assert.Equal(t, tt.code, status.Code(err))
			span := endedSpan(t, recorder)
			assert.Equal(t, tt.wantStatus, span.Status().Code)
			assert.Equal(t, int64(tt.code), spanAttribute(span, "rpc.grpc.status_code").AsInt64())
		})
	}
}

func TestClientTracingSendsTraceContextInMetadata(t *testing.T) {
	tracer, recorder := tracing()
	traced := interceptor.ClientTracing(tracer, propagation.TraceContext{})
	ctx := metadata.AppendToOutgoingContext(context.Background(), "x-request-id", "42")

	var sent metadata.MD
	err := traced(ctx, pushMethod, nil, nil, nil,
		func(ctx context.Context, _ string, _, _ any, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
			sent, _ = metadata.FromOutgoingContext(ctx)
			return nil
		})

	require.NoError(t, err)
	span := endedSpan(t, recorder)
	assert.Equal(t, "push.v1.PushService/SendPush", span.Name())
	assert.Equal(t, trace.SpanKindClient, span.SpanKind())
	assert.Equal(t, otelcodes.Unset, span.Status().Code)
	require.Len(t, sent.Get("traceparent"), 1)
	assert.Equal(t,
		"00-"+span.SpanContext().TraceID().String()+"-"+span.SpanContext().SpanID().String()+"-01",
		sent.Get("traceparent")[0])
	assert.Equal(t, []string{"42"}, sent.Get("x-request-id"))
}

func TestClientTracingMarksFailedCallAsError(t *testing.T) {
	tests := []struct {
		name     string
		err      error
		wantCode codes.Code
	}{
		{name: "status error", err: status.Error(codes.ResourceExhausted, "too many requests"), wantCode: codes.ResourceExhausted},
		{name: "plain error", err: errors.New("connection reset"), wantCode: codes.Unknown},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tracer, recorder := tracing()
			traced := interceptor.ClientTracing(tracer, propagation.TraceContext{})

			err := traced(context.Background(), pushMethod, nil, nil, nil,
				func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error { return tt.err })

			assert.Equal(t, tt.err, err)
			span := endedSpan(t, recorder)
			assert.Equal(t, otelcodes.Error, span.Status().Code)
			assert.Equal(t, tt.wantCode.String(), span.Status().Description)
			assert.Equal(t, int64(tt.wantCode), spanAttribute(span, "rpc.grpc.status_code").AsInt64())
		})
	}
}
