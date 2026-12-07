package interceptor

import (
	"strings"

	"go.opentelemetry.io/otel/attribute"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
	"google.golang.org/grpc/status"
)

const statusCodeKey = attribute.Key("rpc.grpc.status_code")

func rpcMethod(fullMethod string) string {
	return strings.TrimPrefix(fullMethod, "/")
}

func callAttributes(fullMethod string, err error) []attribute.KeyValue {
	return []attribute.KeyValue{
		semconv.RPCMethod(rpcMethod(fullMethod)),
		statusCodeKey.Int64(int64(status.Code(err))),
	}
}
