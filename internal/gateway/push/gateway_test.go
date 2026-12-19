package push_test

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"

	"github.com/betharch/TripGo/internal/gateway/push"
	pushv1 "github.com/betharch/TripGo/internal/generated/push/v1"
	"github.com/betharch/TripGo/internal/resilience/breaker"
	"github.com/betharch/TripGo/internal/resilience/ratelimit"
	"github.com/betharch/TripGo/internal/resilience/retry"
)

const (
	waitTimeout = 5 * time.Second
	operation   = "push.request_position"
	backoff     = 100 * time.Millisecond
)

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

func answer(answers ...codes.Code) (sendFunc, *atomic.Int64) {
	var calls atomic.Int64
	return func(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
		n := int(calls.Add(1))
		if n > len(answers) || answers[n-1] == codes.OK {
			return accept(ctx, req)
		}
		return nil, status.Error(answers[n-1], "stub answer")
	}, &calls
}

type metrics struct {
	allowed atomic.Int64
}

func (*metrics) Retried(context.Context, string)              {}
func (*metrics) RetrySucceeded(context.Context, string)       {}
func (*metrics) RetryExhausted(context.Context, string)       {}
func (m *metrics) Allowed(context.Context, string)            { m.allowed.Add(1) }
func (*metrics) Throttled(context.Context, string)            {}
func (*metrics) BreakerMoved(context.Context, string, string) {}

type clock struct {
	mu     sync.Mutex
	now    time.Time
	pauses []time.Duration
}

func (c *clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *clock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func (c *clock) sleep(d time.Duration) <-chan time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
	c.pauses = append(c.pauses, d)
	ready := make(chan time.Time, 1)
	ready <- c.now
	return ready
}

func (c *clock) waited() []time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]time.Duration(nil), c.pauses...)
}

type setup struct {
	timeout      time.Duration
	attempts     int
	rps          float64
	burst        int
	breaker      breaker.Config
	tokenArrival func(time.Duration) <-chan time.Time
}

func defaults() setup {
	return setup{
		timeout:  waitTimeout,
		attempts: 1,
		rps:      1000,
		burst:    1000,
		breaker:  breaker.Config{FailureThreshold: 1000, OpenTimeout: time.Hour, SuccessThreshold: 1},
	}
}

type env struct {
	gateway *push.Gateway
	clock   *clock
	metrics *metrics
}

func newGateway(t *testing.T, s setup, send sendFunc) env {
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
	return newEnv(pushv1.NewPushServiceClient(conn), s)
}

func newEnv(client pushv1.PushServiceClient, s setup) env {
	c := &clock{now: time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)}
	m := &metrics{}
	log := slog.New(slog.DiscardHandler)
	policy := retry.Policy{MaxAttempts: s.attempts, Initial: backoff, Max: time.Second, Multiplier: 2}
	tokenArrival := s.tokenArrival
	if tokenArrival == nil {
		tokenArrival = c.sleep
	}
	return env{
		gateway: push.New(client, s.timeout,
			retry.New(policy, operation, m, log, c.sleep, func() float64 { return 0.5 }),
			ratelimit.New(s.rps, s.burst, operation, m, log, c.Now, tokenArrival),
			breaker.New(s.breaker, operation, m, log, c.Now)),
		clock:   c,
		metrics: m,
	}
}

func TestRequestPositionSendsContractRequest(t *testing.T) {
	got := make(chan *pushv1.SendPushRequest, 1)
	e := newGateway(t, defaults(), func(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
		got <- req
		return accept(ctx, req)
	})

	err := e.gateway.RequestPosition(t.Context(), tripID, driverID)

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

func TestRequestPositionUsesNewRequestIDForEveryTask(t *testing.T) {
	ids := make(chan string, 2)
	e := newGateway(t, defaults(), func(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
		ids <- req.GetRequestId()
		return accept(ctx, req)
	})

	require.NoError(t, e.gateway.RequestPosition(t.Context(), tripID, driverID))
	require.NoError(t, e.gateway.RequestPosition(t.Context(), tripID, driverID))

	assert.NotEqual(t, <-ids, <-ids)
}

func TestRequestPositionKeepsRequestIDAcrossRetries(t *testing.T) {
	s := defaults()
	s.attempts = 3
	ids := make(chan string, 3)
	fail, _ := answer(codes.Unavailable, codes.Unavailable)
	e := newGateway(t, s, func(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
		ids <- req.GetRequestId()
		return fail(ctx, req)
	})

	require.NoError(t, e.gateway.RequestPosition(t.Context(), tripID, driverID))

	first := <-ids
	assert.Equal(t, first, <-ids)
	assert.Equal(t, first, <-ids)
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
			send, _ := answer(tt.code)
			e := newGateway(t, defaults(), send)

			err := e.gateway.RequestPosition(t.Context(), tripID, driverID)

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

func TestRequestPositionRetriesOnlyTemporaryErrors(t *testing.T) {
	tests := []struct {
		code  codes.Code
		calls int64
	}{
		{code: codes.Unavailable, calls: 2},
		{code: codes.ResourceExhausted, calls: 2},
		{code: codes.DeadlineExceeded, calls: 2},
		{code: codes.InvalidArgument, calls: 1},
		{code: codes.Canceled, calls: 1},
		{code: codes.Internal, calls: 1},
	}
	for _, tt := range tests {
		t.Run(tt.code.String(), func(t *testing.T) {
			s := defaults()
			s.attempts = 3
			send, calls := answer(tt.code)
			e := newGateway(t, s, send)

			err := e.gateway.RequestPosition(t.Context(), tripID, driverID)

			if tt.calls == 1 {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			assert.Equal(t, tt.calls, calls.Load())
		})
	}
}

func TestRequestPositionWaitsAsServerAsks(t *testing.T) {
	tests := []struct {
		name  string
		value string
		set   func(context.Context, metadata.MD) error
		want  time.Duration
	}{
		{name: "trailer", value: "3", set: grpc.SetTrailer, want: 3 * time.Second},
		{name: "one second", value: "1", set: grpc.SetTrailer, want: time.Second},
		{name: "header", value: "2", set: grpc.SetHeader, want: 2 * time.Second},
		{name: "unparsable value", value: "soon", set: grpc.SetTrailer, want: backoff},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := defaults()
			s.attempts = 2
			var calls atomic.Int64
			e := newGateway(t, s, func(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
				if calls.Add(1) > 1 {
					return accept(ctx, req)
				}
				if err := tt.set(ctx, metadata.Pairs("retry-after", tt.value)); err != nil {
					return nil, err
				}
				return nil, status.Error(codes.ResourceExhausted, "global push rate limit exceeded")
			})

			require.NoError(t, e.gateway.RequestPosition(t.Context(), tripID, driverID))

			assert.Equal(t, []time.Duration{tt.want}, e.clock.waited())
		})
	}
}

func TestRequestPositionTakesTokenForEveryAttempt(t *testing.T) {
	s := defaults()
	s.attempts = 3
	send, calls := answer(codes.Unavailable, codes.Unavailable)
	e := newGateway(t, s, send)

	require.NoError(t, e.gateway.RequestPosition(t.Context(), tripID, driverID))

	assert.Equal(t, int64(3), calls.Load())
	assert.Equal(t, int64(3), e.metrics.allowed.Load())
}

func TestRequestPositionDoesNotCallServiceWhileCircuitIsOpen(t *testing.T) {
	s := defaults()
	s.breaker = breaker.Config{FailureThreshold: 2, OpenTimeout: time.Hour, SuccessThreshold: 1}
	send, calls := answer(codes.Unavailable, codes.Unavailable, codes.Unavailable)
	e := newGateway(t, s, send)
	require.ErrorIs(t, e.gateway.RequestPosition(t.Context(), tripID, driverID), push.ErrUnavailable)
	require.ErrorIs(t, e.gateway.RequestPosition(t.Context(), tripID, driverID), push.ErrUnavailable)

	err := e.gateway.RequestPosition(t.Context(), tripID, driverID)

	require.ErrorIs(t, err, push.ErrCircuitOpen)
	require.ErrorIs(t, err, push.ErrUnavailable)
	assert.Equal(t, int64(2), calls.Load())
}

func TestRequestPositionDoesNotAskLimiterWhileCircuitIsOpen(t *testing.T) {
	s := defaults()
	s.rps, s.burst = 1.0/7200, 1
	s.breaker = breaker.Config{FailureThreshold: 1, OpenTimeout: time.Hour, SuccessThreshold: 1}
	var waited atomic.Int64
	s.tokenArrival = func(time.Duration) <-chan time.Time {
		waited.Add(1)
		ready := make(chan time.Time, 1)
		ready <- time.Time{}
		return ready
	}
	send, calls := answer(codes.Unavailable)
	e := newGateway(t, s, send)
	require.ErrorIs(t, e.gateway.RequestPosition(t.Context(), tripID, driverID), push.ErrUnavailable)

	err := e.gateway.RequestPosition(t.Context(), tripID, driverID)

	require.ErrorIs(t, err, push.ErrCircuitOpen)
	assert.Zero(t, waited.Load(), "gateway waited for a token although the circuit is open")
	assert.Equal(t, int64(1), calls.Load())
}

func TestRequestPositionStopsRetryingWhenCircuitOpens(t *testing.T) {
	s := defaults()
	s.attempts = 3
	s.breaker = breaker.Config{FailureThreshold: 1, OpenTimeout: time.Hour, SuccessThreshold: 1}
	send, calls := answer(codes.Unavailable, codes.Unavailable)
	e := newGateway(t, s, send)

	err := e.gateway.RequestPosition(t.Context(), tripID, driverID)

	require.ErrorIs(t, err, push.ErrCircuitOpen)
	assert.Equal(t, int64(1), calls.Load())
	assert.Equal(t, []time.Duration{backoff}, e.clock.waited())
}

func TestRequestPositionDoesNotBlameServiceForOwnRefusal(t *testing.T) {
	s := defaults()
	s.attempts = 3
	s.rps, s.burst = 1, 1
	s.breaker = breaker.Config{FailureThreshold: 1, OpenTimeout: time.Hour, SuccessThreshold: 1}
	s.tokenArrival = func(time.Duration) <-chan time.Time { return nil }
	send, calls := answer()
	e := newGateway(t, s, send)
	require.NoError(t, e.gateway.RequestPosition(t.Context(), tripID, driverID))
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()

	err := e.gateway.RequestPosition(cancelled, tripID, driverID)

	require.ErrorIs(t, err, context.Canceled)
	assert.EqualError(t, err, "wait for rate limiter: context canceled")
	assert.Equal(t, int64(1), calls.Load())
	assert.Empty(t, e.clock.waited(), "limiter refusal was retried")
	e.clock.Advance(time.Second)
	require.NoError(t, e.gateway.RequestPosition(t.Context(), tripID, driverID))
	assert.Equal(t, int64(2), calls.Load())
}

func TestRequestPositionFailsAtOnceWhenTokenComesAfterTaskDeadline(t *testing.T) {
	s := defaults()
	s.attempts = 3
	s.rps, s.burst = 1.0/7200, 1
	s.tokenArrival = func(time.Duration) <-chan time.Time {
		assert.Fail(t, "gateway waited for a token that cannot arrive in time")
		return nil
	}
	send, calls := answer()
	e := newGateway(t, s, send)
	require.NoError(t, e.gateway.RequestPosition(t.Context(), tripID, driverID))
	task, cancel := context.WithTimeout(t.Context(), time.Hour)
	defer cancel()

	err := e.gateway.RequestPosition(task, tripID, driverID)

	require.ErrorIs(t, err, ratelimit.ErrDeadline)
	assert.EqualError(t, err, "wait for rate limiter: token would arrive after the deadline")
	assert.Equal(t, int64(1), calls.Load())
	assert.Empty(t, e.clock.waited(), "limiter refusal was retried")
}

func TestRequestPositionFreesProbeWhenLimiterRefuses(t *testing.T) {
	s := defaults()
	s.rps, s.burst = 0.0001, 1
	s.breaker = breaker.Config{FailureThreshold: 1, OpenTimeout: time.Hour, SuccessThreshold: 1}
	s.tokenArrival = func(time.Duration) <-chan time.Time { return nil }
	send, calls := answer(codes.Unavailable)
	e := newGateway(t, s, send)
	require.ErrorIs(t, e.gateway.RequestPosition(t.Context(), tripID, driverID), push.ErrUnavailable)
	e.clock.Advance(time.Hour)
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()

	require.ErrorIs(t, e.gateway.RequestPosition(cancelled, tripID, driverID), context.Canceled)
	e.clock.Advance(10 * time.Hour)

	require.NoError(t, e.gateway.RequestPosition(t.Context(), tripID, driverID))
	assert.Equal(t, int64(2), calls.Load())
}

func TestRequestPositionDoesNotBlameServiceWhenTaskBudgetEnds(t *testing.T) {
	s := defaults()
	s.breaker = breaker.Config{FailureThreshold: 1, OpenTimeout: time.Hour, SuccessThreshold: 1}
	var calls atomic.Int64
	e := newGateway(t, s, func(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
		if calls.Add(1) == 1 {
			select {
			case <-ctx.Done():
			case <-time.After(waitTimeout):
			}
		}
		return accept(ctx, req)
	})
	task, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()

	err := e.gateway.RequestPosition(task, tripID, driverID)

	require.ErrorIs(t, err, push.ErrTransport)
	assert.Equal(t, codes.DeadlineExceeded, status.Code(err))
	require.NoError(t, e.gateway.RequestPosition(t.Context(), tripID, driverID))
	assert.Equal(t, int64(2), calls.Load())
}

func TestRequestPositionSendsItsDeadlineToTheServer(t *testing.T) {
	s := defaults()
	s.timeout = time.Hour
	left := make(chan time.Duration, 1)
	e := newGateway(t, s, func(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
		deadline, ok := ctx.Deadline()
		if !ok {
			left <- 0
		} else {
			left <- time.Until(deadline)
		}
		return accept(ctx, req)
	})

	require.NoError(t, e.gateway.RequestPosition(t.Context(), tripID, driverID))

	got := <-left
	assert.Greater(t, got, 59*time.Minute)
	assert.LessOrEqual(t, got, time.Hour)
}

func TestRequestPositionStopsAtItsTimeout(t *testing.T) {
	s := defaults()
	s.timeout = 50 * time.Millisecond
	e := newGateway(t, s, func(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
		select {
		case <-ctx.Done():
		case <-time.After(waitTimeout):
		}
		return accept(ctx, req)
	})

	err := e.gateway.RequestPosition(t.Context(), tripID, driverID)

	require.ErrorIs(t, err, push.ErrTransport)
	assert.Equal(t, codes.DeadlineExceeded, status.Code(err))
}

func TestRequestPositionKeepsCallerCancellation(t *testing.T) {
	e := newGateway(t, defaults(), accept)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	err := e.gateway.RequestPosition(ctx, tripID, driverID)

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
	e := newEnv(pushv1.NewPushServiceClient(conn), defaults())

	err = e.gateway.RequestPosition(t.Context(), tripID, driverID)

	require.ErrorIs(t, err, push.ErrUnavailable)
	assert.Equal(t, codes.Unavailable, status.Code(err))
	assert.ErrorContains(t, err, refused.Error())
}
