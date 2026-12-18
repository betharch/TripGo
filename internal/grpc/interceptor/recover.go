package interceptor

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"

	"google.golang.org/grpc"

	"github.com/betharch/TripGo/internal/grpc/domainerror"
)

var errPanic = errors.New("panic in handler")

func Recover(log *slog.Logger) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
		defer func() {
			p := recover()
			if p == nil {
				return
			}
			log.ErrorContext(ctx, "panic recovered",
				"panic", fmt.Sprint(p), "method", rpcMethod(info.FullMethod),
				"stack", string(debug.Stack()))
			resp, err = nil, domainerror.Status(errPanic).Err()
		}()
		return handler(ctx, req)
	}
}
