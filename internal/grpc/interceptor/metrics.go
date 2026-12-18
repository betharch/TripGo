package interceptor

import (
	"context"
	"fmt"
	"time"

	"go.opentelemetry.io/otel/metric"
	"google.golang.org/grpc"
)

func Metrics(meter metric.Meter) (grpc.UnaryServerInterceptor, error) {
	duration, err := durationHistogram(meter, "rpc.server.duration", "Duration of incoming gRPC calls.")
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		start := time.Now()
		resp, err := handler(ctx, req)
		duration.Record(ctx, time.Since(start).Seconds(), metric.WithAttributes(callAttributes(info.FullMethod, err)...))
		return resp, err
	}, nil
}

func ClientMetrics(meter metric.Meter) (grpc.UnaryClientInterceptor, error) {
	duration, err := durationHistogram(meter, "rpc.client.duration", "Duration of outgoing gRPC calls.")
	if err != nil {
		return nil, err
	}
	return func(
		ctx context.Context, fullMethod string, req, reply any,
		cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption,
	) error {
		start := time.Now()
		err := invoker(ctx, fullMethod, req, reply, cc, opts...)
		duration.Record(ctx, time.Since(start).Seconds(), metric.WithAttributes(callAttributes(fullMethod, err)...))
		return err
	}, nil
}

func durationHistogram(meter metric.Meter, name, description string) (metric.Float64Histogram, error) {
	histogram, err := meter.Float64Histogram(name,
		metric.WithUnit("s"), metric.WithDescription(description),
		metric.WithExplicitBucketBoundaries(0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1, 2.5, 5, 7.5, 10))
	if err != nil {
		return nil, fmt.Errorf("create %s: %w", name, err)
	}
	return histogram, nil
}
