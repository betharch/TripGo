package container

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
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
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	reflectionpb "google.golang.org/grpc/reflection/grpc_reflection_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/betharch/TripGo/internal/domain/trip"
	tripv1 "github.com/betharch/TripGo/internal/generated/trip/v1"
	"github.com/betharch/TripGo/internal/grpc/interceptor"
	addpositiongrpc "github.com/betharch/TripGo/internal/grpc/trip/addposition"
	creategrpc "github.com/betharch/TripGo/internal/grpc/trip/create"
	finishgrpc "github.com/betharch/TripGo/internal/grpc/trip/finish"
	getgrpc "github.com/betharch/TripGo/internal/grpc/trip/get"
	listpositionsgrpc "github.com/betharch/TripGo/internal/grpc/trip/listpositions"
	"github.com/betharch/TripGo/internal/model"
)

const tripID = "0190f7a2-0000-7000-8000-000000000001"

type tripsStub struct {
	get func(ctx context.Context, id uuid.UUID) (model.Trip, error)
}

func (tripsStub) Create(_ context.Context, in model.NewTrip) (model.Trip, error) {
	return model.Trip{ID: uuid.MustParse(tripID), DriverID: in.DriverID, Status: trip.StatusActive}, nil
}

func (s tripsStub) Get(ctx context.Context, id uuid.UUID) (model.Trip, error) {
	if s.get != nil {
		return s.get(ctx, id)
	}
	return model.Trip{ID: id, Status: trip.StatusActive}, nil
}

func (tripsStub) Finish(_ context.Context, id uuid.UUID) (model.Trip, error) {
	return model.Trip{ID: id, Status: trip.StatusCompleted}, nil
}

func (tripsStub) Add(_ context.Context, id uuid.UUID, in model.NewPosition) (model.Position, error) {
	return model.Position{ID: 7, TripID: id, Point: in.Point, RecordedAt: in.RecordedAt}, nil
}

func (tripsStub) List(_ context.Context, id uuid.UUID) ([]model.Position, error) {
	return []model.Position{{ID: 7, TripID: id}}, nil
}

func stubServer(trips tripsStub) grpcServer {
	log := slog.New(slog.DiscardHandler)
	return grpcServer{
		create:        creategrpc.New(trips, log),
		get:           getgrpc.New(trips, log),
		finish:        finishgrpc.New(trips, log),
		addPosition:   addpositiongrpc.New(trips, log),
		listPositions: listpositionsgrpc.New(trips, log),
	}
}

func serveGRPC(t *testing.T, s *grpc.Server, opts ...grpc.DialOption) *grpc.ClientConn {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	served := make(chan error, 1)
	go func() { served <- s.Serve(lis) }()

	opts = append(opts,
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	conn, err := grpc.NewClient("passthrough:///bufnet", opts...)
	require.NoError(t, err)
	t.Cleanup(func() {
		assert.NoError(t, conn.Close())
		s.Stop()
		assert.NoError(t, receive(t, served, "grpc server did not stop"))
	})
	return conn
}

func callContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), waitTimeout)
	t.Cleanup(cancel)
	return ctx
}

func TestGRPCServesEveryTripMethod(t *testing.T) {
	client := tripv1.NewTripServiceClient(serveGRPC(t, newGRPCServer(stubServer(tripsStub{}))))
	ctx := callContext(t)
	driverID := "8860b315-ec86-42eb-a17c-7c163d721ff5"
	point := &tripv1.Coordinates{Latitude: 59.9398, Longitude: 30.3146}

	created, err := client.CreateTrip(ctx, &tripv1.CreateTripRequest{
		UserId: "5cb72c04-7650-45c9-a79b-bcdba0631e0c", DriverId: driverID,
		StartPoint: point, EndPoint: point, Price: 1450,
	})
	require.NoError(t, err)
	assert.Equal(t, driverID, created.GetDriverId())

	got, err := client.GetTrip(ctx, &tripv1.GetTripRequest{TripId: tripID})
	require.NoError(t, err)
	assert.Equal(t, tripv1.TripStatus_TRIP_STATUS_ACTIVE, got.GetStatus())

	finished, err := client.FinishTrip(ctx, &tripv1.FinishTripRequest{TripId: tripID})
	require.NoError(t, err)
	assert.Equal(t, tripv1.TripStatus_TRIP_STATUS_COMPLETED, finished.GetStatus())

	recordedAt := time.Date(2026, 12, 6, 12, 5, 0, 0, time.UTC)
	position, err := client.AddPosition(ctx, &tripv1.AddPositionRequest{
		TripId: tripID, Coordinates: point, RecordedAt: timestamppb.New(recordedAt),
	})
	require.NoError(t, err)
	assert.Equal(t, recordedAt, position.GetRecordedAt().AsTime())

	route, err := client.ListPositions(ctx, &tripv1.ListPositionsRequest{TripId: tripID})
	require.NoError(t, err)
	require.Len(t, route.GetPositions(), 1)
	assert.Equal(t, int64(7), route.GetPositions()[0].GetId())
}

func TestGRPCHealthReportsServing(t *testing.T) {
	client := healthpb.NewHealthClient(serveGRPC(t, newGRPCServer(stubServer(tripsStub{}))))
	ctx := callContext(t)

	for _, service := range []string{"", "tripgo.trip.v1.TripService"} {
		resp, err := client.Check(ctx, &healthpb.HealthCheckRequest{Service: service})

		require.NoError(t, err, service)
		assert.Equal(t, healthpb.HealthCheckResponse_SERVING, resp.GetStatus(), service)
	}

	_, err := client.Check(ctx, &healthpb.HealthCheckRequest{Service: "tripgo.trip.v2.TripService"})
	assert.Equal(t, codes.NotFound, status.Code(err))
}

func TestGRPCReflectionListsServices(t *testing.T) {
	conn := serveGRPC(t, newGRPCServer(stubServer(tripsStub{})))

	stream, err := reflectionpb.NewServerReflectionClient(conn).ServerReflectionInfo(callContext(t))
	require.NoError(t, err)
	require.NoError(t, stream.Send(&reflectionpb.ServerReflectionRequest{
		MessageRequest: &reflectionpb.ServerReflectionRequest_ListServices{ListServices: "*"},
	}))
	resp, err := stream.Recv()
	require.NoError(t, err)
	require.NoError(t, stream.CloseSend())
	_, err = stream.Recv()
	require.ErrorIs(t, err, io.EOF)

	names := make([]string, 0, len(resp.GetListServicesResponse().GetService()))
	for _, service := range resp.GetListServicesResponse().GetService() {
		names = append(names, service.GetName())
	}
	assert.Contains(t, names, "tripgo.trip.v1.TripService")
	assert.Contains(t, names, "grpc.health.v1.Health")
}

func TestGRPCPanicBecomesInternalForClientLogMetricAndSpan(t *testing.T) {
	var logs bytes.Buffer
	reader := sdkmetric.NewManualReader()
	recorder := tracetest.NewSpanRecorder()
	interceptors, err := grpcInterceptors(
		slog.New(slog.NewJSONHandler(&logs, nil)),
		sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder)).Tracer("test"),
		propagation.TraceContext{},
		sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("test"),
	)
	require.NoError(t, err)
	trips := tripsStub{get: func(context.Context, uuid.UUID) (model.Trip, error) { panic("boom") }}
	client := tripv1.NewTripServiceClient(serveGRPC(t, newGRPCServer(stubServer(trips), interceptors...)))

	_, err = client.GetTrip(callContext(t), &tripv1.GetTripRequest{TripId: tripID})

	assert.Equal(t, codes.Internal, status.Code(err))
	assert.Equal(t, "Internal server error", status.Convert(err).Message())
	assert.Contains(t, logs.String(), `"msg":"panic recovered","panic":"boom"`)
	assert.Contains(t, logs.String(),
		`"level":"ERROR","msg":"rpc handled","method":"tripgo.trip.v1.TripService/GetTrip","code":"Internal"`)

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &rm))
	require.Len(t, rm.ScopeMetrics, 1)
	require.Len(t, rm.ScopeMetrics[0].Metrics, 1)
	assert.Equal(t, "rpc.server.duration", rm.ScopeMetrics[0].Metrics[0].Name)
	histogram, ok := rm.ScopeMetrics[0].Metrics[0].Data.(metricdata.Histogram[float64])
	require.True(t, ok)
	require.Len(t, histogram.DataPoints, 1)
	code, _ := histogram.DataPoints[0].Attributes.Value("rpc.grpc.status_code")
	assert.Equal(t, int64(codes.Internal), code.AsInt64())

	spans := recorder.Ended()
	require.Len(t, spans, 1)
	assert.Equal(t, "Internal", spans[0].Status().Description)
}

func TestGRPCTraceContextCrossesTheWire(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	tracer := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder)).Tracer("test")
	prop := propagation.TraceContext{}
	interceptors, err := grpcInterceptors(slog.New(slog.DiscardHandler), tracer, prop,
		metricnoop.NewMeterProvider().Meter("test"))
	require.NoError(t, err)
	conn := serveGRPC(t, newGRPCServer(stubServer(tripsStub{}), interceptors...),
		grpc.WithChainUnaryInterceptor(interceptor.ClientTracing(tracer, prop)))

	_, err = tripv1.NewTripServiceClient(conn).GetTrip(callContext(t), &tripv1.GetTripRequest{TripId: tripID})

	require.NoError(t, err)
	spans := recorder.Ended()
	require.Len(t, spans, 2)
	server, client := spans[0], spans[1]
	require.Equal(t, trace.SpanKindServer, server.SpanKind())
	require.Equal(t, trace.SpanKindClient, client.SpanKind())
	assert.Equal(t, client.SpanContext().TraceID(), server.SpanContext().TraceID())
	assert.Equal(t, client.SpanContext().SpanID(), server.Parent().SpanID())
}

type callInFlight struct {
	conn     *grpc.ClientConn
	answered chan error
	release  chan struct{}
	finished chan struct{}
}

func startCallInFlight(t *testing.T, c *Container, waitFor func(ctx context.Context, release <-chan struct{}) error) callInFlight {
	t.Helper()
	call := callInFlight{
		answered: make(chan error, 1),
		release:  make(chan struct{}),
		finished: make(chan struct{}),
	}
	reached := make(chan struct{})
	trips := tripsStub{get: func(ctx context.Context, id uuid.UUID) (model.Trip, error) {
		defer close(call.finished)
		close(reached)
		return model.Trip{ID: id, Status: trip.StatusActive}, waitFor(ctx, call.release)
	}}
	c.Server = &http.Server{ReadHeaderTimeout: time.Second}
	c.GRPC = newGRPCServer(stubServer(trips))
	call.conn = serveGRPC(t, c.GRPC)
	ctx := callContext(t)

	go func() {
		_, err := tripv1.NewTripServiceClient(call.conn).GetTrip(ctx, &tripv1.GetTripRequest{TripId: tripID})
		call.answered <- err
	}()
	receive(t, reached, "call did not reach the handler")
	return call
}

func TestStopServersLetsCallInFlightFinish(t *testing.T) {
	var logs bytes.Buffer
	c := &Container{Log: slog.New(slog.NewJSONHandler(&logs, nil))}
	call := startCallInFlight(t, c, func(_ context.Context, release <-chan struct{}) error {
		<-release
		return nil
	})
	stopped := make(chan struct{})

	go func() {
		defer close(stopped)
		c.stopServers(t.Context())
	}()
	require.True(t, call.conn.WaitForStateChange(callContext(t), connectivity.Ready),
		"client did not learn that the server is stopping")
	select {
	case <-stopped:
		t.Fatal("servers stopped while a call was in flight")
	default:
	}
	close(call.release)

	require.NoError(t, receive(t, call.answered, "call in flight was not answered"))
	receive(t, stopped, "servers did not stop after the call finished")
	assert.Empty(t, logs.String())
}

func TestExpiredBudgetAbortsCallInFlight(t *testing.T) {
	var logs bytes.Buffer
	c := &Container{Log: slog.New(slog.NewJSONHandler(&logs, nil))}
	call := startCallInFlight(t, c, func(ctx context.Context, _ <-chan struct{}) error {
		<-ctx.Done()
		return ctx.Err()
	})
	expired, cancel := context.WithCancel(t.Context())
	cancel()

	c.stopServers(expired)

	err := receive(t, call.answered, "call in flight was not aborted")
	assert.Equal(t, codes.Unavailable, status.Code(err))
	receive(t, call.finished, "handler did not see the cancellation")
	assert.Contains(t, logs.String(), `"level":"ERROR"`)
	assert.Contains(t, logs.String(), "stopping grpc calls forcibly")
}
