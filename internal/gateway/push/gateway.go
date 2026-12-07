package push

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pushv1 "github.com/betharch/TripGo/internal/generated/push/v1"
)

var (
	ErrTransport   = errors.New("push service did not respond")
	ErrUnavailable = errors.New("push service is unavailable")
	ErrRejected    = errors.New("push service rejected the request")
)

type Gateway struct {
	client  pushv1.PushServiceClient
	timeout time.Duration
}

func New(client pushv1.PushServiceClient, timeout time.Duration) *Gateway {
	return &Gateway{client: client, timeout: timeout}
}

func (g *Gateway) RequestPosition(ctx context.Context, tripID, driverID uuid.UUID) error {
	ctx, cancel := context.WithTimeout(ctx, g.timeout)
	defer cancel()

	_, err := g.client.SendPush(ctx, &pushv1.SendPushRequest{
		RequestId:   uuid.NewString(),
		RecipientId: driverID.String(),
		Kind:        pushv1.PushKind_PUSH_KIND_REQUEST_POSITION,
		Data:        map[string]string{"trip_id": tripID.String()},
	})
	switch status.Code(err) {
	case codes.OK:
		return nil
	case codes.Unavailable, codes.ResourceExhausted:
		return fmt.Errorf("%w: %w", ErrUnavailable, err)
	case codes.DeadlineExceeded, codes.Canceled:
		return fmt.Errorf("%w: %w", ErrTransport, err)
	default:
		return fmt.Errorf("%w: %w", ErrRejected, err)
	}
}
