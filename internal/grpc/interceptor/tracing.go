package interceptor

import (
	"context"

	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func Tracing(tracer trace.Tracer, prop propagation.TextMapPropagator) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		incoming, _ := metadata.FromIncomingContext(ctx)
		ctx = prop.Extract(ctx, metadataCarrier(incoming))
		ctx, span := tracer.Start(ctx, rpcMethod(info.FullMethod),
			trace.WithSpanKind(trace.SpanKindServer),
			trace.WithAttributes(semconv.RPCSystemNameGRPC))
		defer span.End()

		resp, err := handler(ctx, req)

		span.SetAttributes(callAttributes(info.FullMethod, err)...)
		if code := status.Code(err); code == codes.Internal {
			span.SetStatus(otelcodes.Error, code.String())
		}
		return resp, err
	}
}

func ClientTracing(tracer trace.Tracer, prop propagation.TextMapPropagator) grpc.UnaryClientInterceptor {
	return func(
		ctx context.Context, fullMethod string, req, reply any,
		cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption,
	) error {
		ctx, span := tracer.Start(ctx, rpcMethod(fullMethod),
			trace.WithSpanKind(trace.SpanKindClient),
			trace.WithAttributes(semconv.RPCSystemNameGRPC))
		defer span.End()

		outgoing, _ := metadata.FromOutgoingContext(ctx)
		outgoing = outgoing.Copy()
		prop.Inject(ctx, metadataCarrier(outgoing))
		ctx = metadata.NewOutgoingContext(ctx, outgoing)

		err := invoker(ctx, fullMethod, req, reply, cc, opts...)

		span.SetAttributes(callAttributes(fullMethod, err)...)
		if err != nil {
			span.SetStatus(otelcodes.Error, status.Code(err).String())
		}
		return err
	}
}

type metadataCarrier metadata.MD

func (c metadataCarrier) Get(key string) string {
	values := metadata.MD(c).Get(key)
	if len(values) == 0 {
		return ""
	}
	return values[0]
}

func (c metadataCarrier) Set(key, value string) {
	metadata.MD(c).Set(key, value)
}

func (c metadataCarrier) Keys() []string {
	keys := make([]string, 0, len(c))
	for key := range c {
		keys = append(keys, key)
	}
	return keys
}
