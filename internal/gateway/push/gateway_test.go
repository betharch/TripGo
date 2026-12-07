package push_test

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"

	"github.com/betharch/TripGo/internal/gateway/push"
	pushv1 "github.com/betharch/TripGo/internal/generated/push/v1"
)

const waitTimeout = 5 * time.Second

var (
	tripID   = uuid.MustParse("1f0a9c62-4a1c-4f2e-9d33-2a4bb0f0b111")
	driverID = uuid.MustParse("8860b315-ec86-42eb-a17c-7c163d721ff5")
)

type sendFunc func(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error)

type pushStub struct {
	pushv1.UnimplementedPushServiceServer
	send sendFunc
}

func (s pushStub) SendPush(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
	return s.send(ctx, req)
}

func accept(context.Context, *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
	return &pushv1.SendPushResponse{MessageId: "m-1"}, nil
}

func newGateway(t *testing.T, timeout time.Duration, send sendFunc) *push.Gateway {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	pushv1.RegisterPushServiceServer(srv, pushStub{send: send})
	served := make(chan error, 1)
	go func() { served <- srv.Serve(lis) }()

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() {
		assert.NoError(t, conn.Close())
		srv.Stop()
		assert.NoError(t, <-served)
	})
	return push.New(pushv1.NewPushServiceClient(conn), timeout)
}

func TestRequestPositionSendsContractRequest(t *testing.T) {
	got := make(chan *pushv1.SendPushRequest, 1)
	gateway := newGateway(t, waitTimeout, func(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
		got <- req
		return accept(ctx, req)
	})

	err := gateway.RequestPosition(t.Context(), tripID, driverID)

	require.NoError(t, err)
	req := <-got
	assert.NoError(t, uuid.Validate(req.GetRequestId()))
	want := &pushv1.SendPushRequest{
		RequestId:   req.GetRequestId(),
		RecipientId: driverID.String(),
		Kind:        pushv1.PushKind_PUSH_KIND_REQUEST_POSITION,
		Data:        map[string]string{"trip_id": tripID.String()},
	}
	assert.True(t, proto.Equal(want, req), "got %v", req)
}

func TestRequestPositionUsesNewRequestIDForEveryAttempt(t *testing.T) {
	ids := make(chan string, 2)
	gateway := newGateway(t, waitTimeout, func(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
		ids <- req.GetRequestId()
		return accept(ctx, req)
	})

	require.NoError(t, gateway.RequestPosition(t.Context(), tripID, driverID))
	require.NoError(t, gateway.RequestPosition(t.Context(), tripID, driverID))

	assert.NotEqual(t, <-ids, <-ids)
}

func TestRequestPositionClassifiesResponses(t *testing.T) {
	sentinels := []error{push.ErrTransport, push.ErrUnavailable, push.ErrRejected}
	tests := []struct {
		name string
		code codes.Code
		want error
	}{
		{name: "accepted", code: codes.OK},
		{name: "injected failure", code: codes.Unavailable, want: push.ErrUnavailable},
		{name: "rate limited", code: codes.ResourceExhausted, want: push.ErrUnavailable},
		{name: "deadline expired on the server", code: codes.DeadlineExceeded, want: push.ErrTransport},
		{name: "cancelled on the server", code: codes.Canceled, want: push.ErrTransport},
		{name: "invalid request", code: codes.InvalidArgument, want: push.ErrRejected},
		{name: "server failure", code: codes.Internal, want: push.ErrRejected},
		{name: "unknown method", code: codes.Unimplemented, want: push.ErrRejected},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gateway := newGateway(t, waitTimeout, func(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
				if tt.code != codes.OK {
					return nil, status.Error(tt.code, "stub answer")
				}
				return accept(ctx, req)
			})

			err := gateway.RequestPosition(t.Context(), tripID, driverID)

			if tt.want == nil {
				require.NoError(t, err)
				return
			}
			for _, sentinel := range sentinels {
				assert.Equal(t, errors.Is(tt.want, sentinel), errors.Is(err, sentinel), sentinel.Error())
			}
			assert.Equal(t, tt.code, status.Code(err))
			assert.ErrorContains(t, err, "code = "+tt.code.String())
		})
	}
}

func TestRequestPositionSendsItsDeadlineToTheServer(t *testing.T) {
	left := make(chan time.Duration, 1)
	gateway := newGateway(t, time.Hour, func(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
		deadline, ok := ctx.Deadline()
		if !ok {
			left <- 0
		} else {
			left <- time.Until(deadline)
		}
		return accept(ctx, req)
	})

	require.NoError(t, gateway.RequestPosition(t.Context(), tripID, driverID))

	got := <-left
	assert.Greater(t, got, 59*time.Minute)
	assert.LessOrEqual(t, got, time.Hour)
}

func TestRequestPositionStopsAtItsTimeout(t *testing.T) {
	gateway := newGateway(t, 50*time.Millisecond, func(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
		select {
		case <-ctx.Done():
		case <-time.After(waitTimeout):
		}
		return accept(ctx, req)
	})

	err := gateway.RequestPosition(t.Context(), tripID, driverID)

	require.ErrorIs(t, err, push.ErrTransport)
	assert.Equal(t, codes.DeadlineExceeded, status.Code(err))
}

func TestRequestPositionKeepsCallerCancellation(t *testing.T) {
	gateway := newGateway(t, waitTimeout, accept)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	err := gateway.RequestPosition(ctx, tripID, driverID)

	require.ErrorIs(t, err, push.ErrTransport)
	assert.Equal(t, codes.Canceled, status.Code(err))
}

func TestRequestPositionReportsUnreachableService(t *testing.T) {
	refused := errors.New("connect: connection refused")
	conn, err := grpc.NewClient("passthrough:///push.invalid",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return nil, refused }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, conn.Close()) })
	gateway := push.New(pushv1.NewPushServiceClient(conn), waitTimeout)

	err = gateway.RequestPosition(t.Context(), tripID, driverID)

	require.ErrorIs(t, err, push.ErrUnavailable)
	assert.Equal(t, codes.Unavailable, status.Code(err))
	assert.ErrorContains(t, err, refused.Error())
}
