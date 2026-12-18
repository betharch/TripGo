package container

import (
	"context"
	"fmt"
	"log/slog"

	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"

	tripv1 "github.com/betharch/TripGo/internal/generated/trip/v1"
	"github.com/betharch/TripGo/internal/grpc/interceptor"
	addpositiongrpc "github.com/betharch/TripGo/internal/grpc/trip/addposition"
	creategrpc "github.com/betharch/TripGo/internal/grpc/trip/create"
	finishgrpc "github.com/betharch/TripGo/internal/grpc/trip/finish"
	getgrpc "github.com/betharch/TripGo/internal/grpc/trip/get"
	listpositionsgrpc "github.com/betharch/TripGo/internal/grpc/trip/listpositions"
)

type grpcServer struct {
	tripv1.UnimplementedTripServiceServer

	create        *creategrpc.Handler
	get           *getgrpc.Handler
	finish        *finishgrpc.Handler
	addPosition   *addpositiongrpc.Handler
	listPositions *listpositionsgrpc.Handler
}

func (s grpcServer) CreateTrip(ctx context.Context, req *tripv1.CreateTripRequest) (*tripv1.Trip, error) {
	return s.create.Handle(ctx, req)
}

func (s grpcServer) GetTrip(ctx context.Context, req *tripv1.GetTripRequest) (*tripv1.Trip, error) {
	return s.get.Handle(ctx, req)
}

func (s grpcServer) FinishTrip(ctx context.Context, req *tripv1.FinishTripRequest) (*tripv1.Trip, error) {
	return s.finish.Handle(ctx, req)
}

func (s grpcServer) AddPosition(ctx context.Context, req *tripv1.AddPositionRequest) (*tripv1.Position, error) {
	return s.addPosition.Handle(ctx, req)
}

func (s grpcServer) ListPositions(
	ctx context.Context, req *tripv1.ListPositionsRequest,
) (*tripv1.ListPositionsResponse, error) {
	return s.listPositions.Handle(ctx, req)
}

func grpcInterceptors(
	log *slog.Logger, tracer trace.Tracer, prop propagation.TextMapPropagator, meter metric.Meter,
) ([]grpc.UnaryServerInterceptor, error) {
	duration, err := interceptor.Metrics(meter)
	if err != nil {
		return nil, err
	}
	return []grpc.UnaryServerInterceptor{
		interceptor.Tracing(tracer, prop),
		interceptor.Logging(log),
		duration,
		interceptor.Recover(log),
	}, nil
}

func newGRPCServer(srv grpcServer, interceptors ...grpc.UnaryServerInterceptor) *grpc.Server {
	s := grpc.NewServer(grpc.ChainUnaryInterceptor(interceptors...))
	tripv1.RegisterTripServiceServer(s, srv)

	checks := health.NewServer()
	checks.SetServingStatus(tripv1.TripService_ServiceDesc.ServiceName, healthpb.HealthCheckResponse_SERVING)
	healthpb.RegisterHealthServer(s, checks)

	reflection.Register(s)
	return s
}

func newPushConn(
	addr string, tracer trace.Tracer, prop propagation.TextMapPropagator, meter metric.Meter,
) (*grpc.ClientConn, error) {
	duration, err := interceptor.ClientMetrics(meter)
	if err != nil {
		return nil, err
	}
	conn, err := grpc.NewClient(addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDisableServiceConfig(),
		grpc.WithChainUnaryInterceptor(interceptor.ClientTracing(tracer, prop), duration))
	if err != nil {
		return nil, fmt.Errorf("create push service client: %w", err)
	}
	return conn, nil
}
