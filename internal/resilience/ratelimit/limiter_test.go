package ratelimit_test

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/betharch/TripGo/internal/resilience/ratelimit"
)

const (
	operation   = "push.request_position"
	waitTimeout = 5 * time.Second
)

type clock struct {
	mu    sync.Mutex
	now   time.Time
	waits []time.Duration
}

func newClock() *clock {
	return &clock{now: time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)}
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
	c.waits = append(c.waits, d)
	ready := make(chan time.Time, 1)
	ready <- c.now
	return ready
}

func never(time.Duration) <-chan time.Time { return nil }

func newLimiter(
	t *testing.T, rps float64, burst int, c *clock, after func(time.Duration) <-chan time.Time,
) (*ratelimit.Limiter, *MockdecisionMetrics) {
	t.Helper()
	metrics := NewMockdecisionMetrics(gomock.NewController(t))
	return ratelimit.New(rps, burst, operation, metrics, slog.New(slog.DiscardHandler), c.Now, after), metrics
}

func wait(ctx context.Context, t *testing.T, l *ratelimit.Limiter) error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- l.Wait(ctx) }()
	return receive(t, done, "limiter did not return")
}

func TestWaitLetsBurstThroughAtOnce(t *testing.T) {
	c := newClock()
	l, metrics := newLimiter(t, 1, 5, c, c.sleep)
	metrics.EXPECT().Allowed(gomock.Any(), operation).Times(5)
	metrics.EXPECT().Throttled(gomock.Any(), operation)

	for range 5 {
		require.NoError(t, wait(t.Context(), t, l))
	}
	assert.Empty(t, c.waits)

	require.NoError(t, wait(t.Context(), t, l))
	assert.Equal(t, []time.Duration{time.Second}, c.waits)
}

func TestWaitPassesAboutRPSRequestsPerSecond(t *testing.T) {
	c := newClock()
	l, metrics := newLimiter(t, 10, 1, c, c.sleep)
	metrics.EXPECT().Allowed(gomock.Any(), operation)
	metrics.EXPECT().Throttled(gomock.Any(), operation).Times(10)
	start := c.Now()

	passed := 0
	for {
		require.NoError(t, wait(t.Context(), t, l))
		if c.Now().Sub(start) >= time.Second {
			break
		}
		passed++
	}

	assert.Equal(t, 10, passed)
}

func TestWaitKeepsAtMostBurstAfterIdle(t *testing.T) {
	c := newClock()
	l, metrics := newLimiter(t, 10, 2, c, c.sleep)
	metrics.EXPECT().Allowed(gomock.Any(), operation).Times(4)
	metrics.EXPECT().Throttled(gomock.Any(), operation)
	require.NoError(t, wait(t.Context(), t, l))
	require.NoError(t, wait(t.Context(), t, l))

	c.Advance(time.Hour)
	require.NoError(t, wait(t.Context(), t, l))
	require.NoError(t, wait(t.Context(), t, l))
	assert.Empty(t, c.waits)

	require.NoError(t, wait(t.Context(), t, l))
	assert.Equal(t, []time.Duration{100 * time.Millisecond}, c.waits)
}

func TestWaitGivesLastTokenToOneOfConcurrentCallers(t *testing.T) {
	const callers = 32
	c := newClock()
	l, metrics := newLimiter(t, 1, 1, c, never)
	metrics.EXPECT().Allowed(gomock.Any(), operation).Times(2)
	metrics.EXPECT().Throttled(gomock.Any(), operation).Times(callers)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	errs := make(chan error, callers)
	for range callers {
		go func() { errs <- l.Wait(ctx) }()
	}

	passed := 0
	for range callers {
		err := receive(t, errs, "limiter kept a caller with an ended context waiting")
		if err == nil {
			passed++
			continue
		}
		require.ErrorIs(t, err, context.Canceled)
	}
	assert.Equal(t, 1, passed)

	c.Advance(time.Second)
	require.NoError(t, wait(ctx, t, l), "refused callers did not give their tokens back")
	require.ErrorIs(t, wait(ctx, t, l), context.Canceled, "refused callers gave back more than they took")
}

func TestWaitStopsWhenContextIsCancelled(t *testing.T) {
	waiting := make(chan time.Duration, 1)
	l, metrics := newLimiter(t, 1, 1, newClock(), func(d time.Duration) <-chan time.Time {
		waiting <- d
		return nil
	})
	metrics.EXPECT().Allowed(gomock.Any(), operation)
	metrics.EXPECT().Throttled(gomock.Any(), operation)
	require.NoError(t, wait(t.Context(), t, l))
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)

	go func() { done <- l.Wait(ctx) }()
	assert.Equal(t, time.Second, receive(t, waiting, "limiter did not start waiting"))
	cancel()

	require.ErrorIs(t, receive(t, done, "limiter did not stop waiting"), context.Canceled)
}

func receive[T any](t *testing.T, ch <-chan T, msg string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(waitTimeout):
		require.FailNow(t, msg)
		var zero T
		return zero
	}
}

func TestWaitGivesTokensInOrderOfArrival(t *testing.T) {
	c := newClock()
	waits := make(chan time.Duration, 3)
	l, metrics := newLimiter(t, 10, 1, c, func(d time.Duration) <-chan time.Time {
		waits <- d
		return nil
	})
	metrics.EXPECT().Allowed(gomock.Any(), operation)
	metrics.EXPECT().Throttled(gomock.Any(), operation).Times(3)
	require.NoError(t, wait(t.Context(), t, l))
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 3)

	got := make([]time.Duration, 0, 3)
	for range 3 {
		go func() { done <- l.Wait(ctx) }()
		got = append(got, receive(t, waits, "limiter did not start waiting"))
	}
	cancel()
	for range 3 {
		require.ErrorIs(t, receive(t, done, "limiter did not stop waiting"), context.Canceled)
	}

	assert.Equal(t, []time.Duration{100 * time.Millisecond, 200 * time.Millisecond, 300 * time.Millisecond}, got)
}

func TestWaitReturnsTokenWhenCancelled(t *testing.T) {
	c := newClock()
	l, metrics := newLimiter(t, 1, 1, c, func(time.Duration) <-chan time.Time { return nil })
	metrics.EXPECT().Allowed(gomock.Any(), operation).Times(2)
	metrics.EXPECT().Throttled(gomock.Any(), operation)
	require.NoError(t, wait(t.Context(), t, l))
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, wait(cancelled, t, l), context.Canceled)

	c.Advance(time.Second)

	require.NoError(t, wait(t.Context(), t, l))
}

func TestWaitLogsWhenThrottled(t *testing.T) {
	c := newClock()
	var logs bytes.Buffer
	metrics := NewMockdecisionMetrics(gomock.NewController(t))
	metrics.EXPECT().Allowed(gomock.Any(), operation)
	metrics.EXPECT().Throttled(gomock.Any(), operation)
	l := ratelimit.New(1, 1, operation, metrics, slog.New(slog.NewJSONHandler(&logs, nil)), c.Now, c.sleep)

	require.NoError(t, wait(t.Context(), t, l))
	assert.Empty(t, logs.String())
	require.NoError(t, wait(t.Context(), t, l))

	var record map[string]any
	require.NoError(t, json.Unmarshal(logs.Bytes(), &record))
	delete(record, "time")
	assert.Equal(t, map[string]any{
		"level": "WARN", "msg": "rate limit reached", "operation": operation, "wait_ms": float64(1000),
	}, record)
}

func TestWaitRefusesAtOnceWhenTokenComesAfterDeadline(t *testing.T) {
	const everyTwoHours = 1.0 / 7200
	c := newClock()
	l, metrics := newLimiter(t, everyTwoHours, 1, c, func(time.Duration) <-chan time.Time {
		assert.Fail(t, "limiter waited for a token that cannot arrive in time")
		return nil
	})
	metrics.EXPECT().Allowed(gomock.Any(), operation).Times(2)
	metrics.EXPECT().Throttled(gomock.Any(), operation)
	require.NoError(t, wait(t.Context(), t, l))
	inAnHour, cancel := context.WithTimeout(t.Context(), time.Hour)
	defer cancel()

	require.ErrorIs(t, wait(inAnHour, t, l), ratelimit.ErrDeadline)

	c.Advance(2 * time.Hour)
	require.NoError(t, wait(t.Context(), t, l))
}
