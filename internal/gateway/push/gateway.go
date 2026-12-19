package push

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	pushv1 "github.com/betharch/TripGo/internal/generated/push/v1"
	"github.com/betharch/TripGo/internal/resilience/breaker"
)

const retryAfterKey = "retry-after"

var (
	ErrTransport   = errors.New("push service did not respond")
	ErrUnavailable = errors.New("push service is unavailable")
	ErrRejected    = errors.New("push service rejected the request")
	ErrCircuitOpen = errors.New("circuit breaker is open")
)

type Gateway struct {
	client  pushv1.PushServiceClient
	timeout time.Duration
	retries retrier
	limiter limiter
	circuit circuit
}

func New(client pushv1.PushServiceClient, timeout time.Duration, retries retrier, limiter limiter, circuit circuit) *Gateway {
	return &Gateway{client: client, timeout: timeout, retries: retries, limiter: limiter, circuit: circuit}
}

func (g *Gateway) RequestPosition(ctx context.Context, tripID, driverID uuid.UUID) error {
	req := &pushv1.SendPushRequest{
		RequestId:   uuid.NewString(),
		RecipientId: driverID.String(),
		Kind:        pushv1.PushKind_PUSH_KIND_REQUEST_POSITION,
		Data:        map[string]string{"trip_id": tripID.String()},
	}
	var serverDelay time.Duration
	return g.retries.Do(ctx,
		func(ctx context.Context) error {
			var err error
			serverDelay, err = g.attempt(ctx, req)
			return err
		},
		func(err error) (bool, time.Duration) {
			return retryable(err), serverDelay
		})
}

func (g *Gateway) attempt(ctx context.Context, req *pushv1.SendPushRequest) (time.Duration, error) {
	permit, ok := g.circuit.Acquire(ctx)
	if !ok {
		return 0, fmt.Errorf("%w: %w", ErrUnavailable, ErrCircuitOpen)
	}
	if err := g.limiter.Wait(ctx); err != nil {
		permit.Finish(ctx, breaker.Ignored)
		return 0, fmt.Errorf("wait for rate limiter: %w", err)
	}
	serverDelay, err := g.send(ctx, req)
	permit.Finish(ctx, verdict(ctx, err))
	return serverDelay, err
}

func (g *Gateway) send(ctx context.Context, req *pushv1.SendPushRequest) (time.Duration, error) {
	ctx, cancel := context.WithTimeout(ctx, g.timeout)
	defer cancel()

	var header, trailer metadata.MD
	_, err := g.client.SendPush(ctx, req, grpc.Header(&header), grpc.Trailer(&trailer))
	switch status.Code(err) {
	case codes.OK:
		return 0, nil
	case codes.ResourceExhausted:
		return retryAfter(trailer, header), fmt.Errorf("%w: %w", ErrUnavailable, err)
	case codes.Unavailable:
		return 0, fmt.Errorf("%w: %w", ErrUnavailable, err)
	case codes.DeadlineExceeded, codes.Canceled:
		return 0, fmt.Errorf("%w: %w", ErrTransport, err)
	default:
		return 0, fmt.Errorf("%w: %w", ErrRejected, err)
	}
}

func retryable(err error) bool {
	switch status.Code(err) {
	case codes.Unavailable, codes.ResourceExhausted, codes.DeadlineExceeded:
		return true
	default:
		return false
	}
}

func verdict(ctx context.Context, err error) breaker.Outcome {
	if ctx.Err() != nil {
		return breaker.Ignored
	}
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded:
		return breaker.Failure
	case codes.Canceled:
		return breaker.Ignored
	default:
		return breaker.Success
	}
}

func retryAfter(mds ...metadata.MD) time.Duration {
	for _, md := range mds {
		for _, value := range md.Get(retryAfterKey) {
			if seconds, err := strconv.Atoi(value); err == nil && seconds > 0 {
				return time.Duration(seconds) * time.Second
			}
		}
	}
	return 0
}
