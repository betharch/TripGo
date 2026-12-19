package breaker_test

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/betharch/TripGo/internal/resilience/breaker"
)

const (
	operation   = "push.request_position"
	openTimeout = 10 * time.Second
)

var cfg = breaker.Config{FailureThreshold: 3, OpenTimeout: openTimeout, SuccessThreshold: 2}

type clock struct {
	mu  sync.Mutex
	now time.Time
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

func newBreaker(t *testing.T, cfg breaker.Config) (*breaker.Breaker, *MocktransitionMetrics, *clock) {
	t.Helper()
	c := &clock{now: time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)}
	metrics := NewMocktransitionMetrics(gomock.NewController(t))
	return breaker.New(cfg, operation, metrics, slog.New(slog.DiscardHandler), c.Now), metrics, c
}

func expectMoves(metrics *MocktransitionMetrics, states ...breaker.State) {
	calls := make([]any, 0, len(states))
	for _, state := range states {
		calls = append(calls, metrics.EXPECT().BreakerMoved(gomock.Any(), operation, string(state)))
	}
	gomock.InOrder(calls...)
}

func call(ctx context.Context, t *testing.T, b *breaker.Breaker, outcome breaker.Outcome) {
	t.Helper()
	permit, ok := b.Acquire(ctx)
	require.True(t, ok, "breaker rejected the call")
	permit.Finish(ctx, outcome)
}

func acquired(ctx context.Context, b *breaker.Breaker) bool {
	_, ok := b.Acquire(ctx)
	return ok
}

func TestBreakerGoesThroughFullCycle(t *testing.T) {
	ctx := t.Context()
	b, metrics, c := newBreaker(t, cfg)
	expectMoves(metrics, breaker.Open, breaker.HalfOpen, breaker.Closed)

	for range cfg.FailureThreshold {
		call(ctx, t, b, breaker.Failure)
	}
	assert.False(t, acquired(ctx, b), "open breaker let a call through")

	c.Advance(openTimeout)
	first, ok := b.Acquire(ctx)
	require.True(t, ok, "half-open breaker rejected the first probe")
	second, ok := b.Acquire(ctx)
	require.True(t, ok, "half-open breaker rejected the second probe")
	assert.False(t, acquired(ctx, b), "half-open breaker let more probes through than successes it needs")

	first.Finish(ctx, breaker.Success)
	assert.False(t, acquired(ctx, b), "half-open breaker gave a third probe after one success")
	second.Finish(ctx, breaker.Success)
	assert.True(t, acquired(ctx, b), "closed breaker rejected a call")

	call(ctx, t, b, breaker.Failure)
	assert.True(t, acquired(ctx, b), "closed breaker remembered failures from before it opened")
}

func TestBreakerReopensWhenProbeFails(t *testing.T) {
	ctx := t.Context()
	b, metrics, c := newBreaker(t, cfg)
	expectMoves(metrics, breaker.Open, breaker.HalfOpen, breaker.Open, breaker.HalfOpen)
	for range cfg.FailureThreshold {
		call(ctx, t, b, breaker.Failure)
	}
	c.Advance(openTimeout)

	call(ctx, t, b, breaker.Failure)

	assert.False(t, acquired(ctx, b), "breaker let a call through right after a failed probe")
	c.Advance(openTimeout - time.Nanosecond)
	assert.False(t, acquired(ctx, b), "breaker ended the pause early")
	c.Advance(time.Nanosecond)
	assert.True(t, acquired(ctx, b), "breaker did not probe again after the pause")
}

func TestBreakerOpensOnlyOnFailuresInARow(t *testing.T) {
	ctx := t.Context()
	b, metrics, _ := newBreaker(t, cfg)
	expectMoves(metrics, breaker.Open)

	call(ctx, t, b, breaker.Failure)
	call(ctx, t, b, breaker.Failure)
	call(ctx, t, b, breaker.Success)
	call(ctx, t, b, breaker.Failure)
	call(ctx, t, b, breaker.Failure)
	assert.True(t, acquired(ctx, b), "breaker opened although a success broke the series")

	call(ctx, t, b, breaker.Failure)
	assert.False(t, acquired(ctx, b), "breaker stayed closed after three failures in a row")
}

func TestBreakerDoesNotCountIgnoredCalls(t *testing.T) {
	ctx := t.Context()
	b, metrics, _ := newBreaker(t, cfg)
	expectMoves(metrics, breaker.Open)

	call(ctx, t, b, breaker.Failure)
	call(ctx, t, b, breaker.Failure)
	call(ctx, t, b, breaker.Ignored)
	call(ctx, t, b, breaker.Failure)

	assert.False(t, acquired(ctx, b), "an ignored call broke the series of failures")
}

func TestBreakerFreesProbeSlotWhenProbeIsIgnored(t *testing.T) {
	ctx := t.Context()
	b, metrics, c := newBreaker(t, breaker.Config{FailureThreshold: 1, OpenTimeout: openTimeout, SuccessThreshold: 1})
	expectMoves(metrics, breaker.Open, breaker.HalfOpen, breaker.Closed)
	call(ctx, t, b, breaker.Failure)
	c.Advance(openTimeout)

	probe, ok := b.Acquire(ctx)
	require.True(t, ok)
	assert.False(t, acquired(ctx, b), "second probe let through while the first is in flight")
	probe.Finish(ctx, breaker.Ignored)

	call(ctx, t, b, breaker.Success)
	assert.True(t, acquired(ctx, b), "breaker did not close after the probe succeeded")
}

func TestBreakerIgnoresCallsStartedBeforeStateChanged(t *testing.T) {
	ctx := t.Context()
	b, metrics, c := newBreaker(t, breaker.Config{FailureThreshold: 2, OpenTimeout: openTimeout, SuccessThreshold: 1})
	expectMoves(metrics, breaker.Open, breaker.HalfOpen, breaker.Closed)
	slow, ok := b.Acquire(ctx)
	require.True(t, ok)
	call(ctx, t, b, breaker.Failure)
	call(ctx, t, b, breaker.Failure)
	c.Advance(openTimeout)
	call(ctx, t, b, breaker.Success)

	slow.Finish(ctx, breaker.Failure)
	call(ctx, t, b, breaker.Failure)

	assert.True(t, acquired(ctx, b), "a call started before the breaker opened was counted after it closed")
}

func TestBreakerStateIsSharedByConcurrentCallers(t *testing.T) {
	const callers = 32
	ctx := t.Context()
	b, metrics, _ := newBreaker(t, breaker.Config{FailureThreshold: 5, OpenTimeout: openTimeout, SuccessThreshold: 1})
	expectMoves(metrics, breaker.Open)

	var wg sync.WaitGroup
	for range callers {
		wg.Go(func() {
			if permit, ok := b.Acquire(ctx); ok {
				permit.Finish(ctx, breaker.Failure)
			}
		})
	}
	wg.Wait()

	assert.False(t, acquired(ctx, b), "breaker stayed closed after concurrent failures")
}

func TestBreakerLogsTransitions(t *testing.T) {
	ctx := t.Context()
	c := &clock{now: time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)}
	var logs bytes.Buffer
	metrics := NewMocktransitionMetrics(gomock.NewController(t))
	expectMoves(metrics, breaker.Open, breaker.HalfOpen, breaker.Closed)
	b := breaker.New(breaker.Config{FailureThreshold: 1, OpenTimeout: openTimeout, SuccessThreshold: 1},
		operation, metrics, slog.New(slog.NewJSONHandler(&logs, nil)), c.Now)

	call(ctx, t, b, breaker.Failure)
	c.Advance(openTimeout)
	call(ctx, t, b, breaker.Success)

	var got []map[string]any
	for line := range strings.Lines(logs.String()) {
		var record map[string]any
		require.NoError(t, json.Unmarshal([]byte(line), &record))
		delete(record, "time")
		got = append(got, record)
	}
	changed := func(state breaker.State) map[string]any {
		return map[string]any{
			"level": "INFO", "msg": "circuit breaker state changed", "operation": operation, "state": string(state),
		}
	}
	assert.Equal(t, []map[string]any{
		{
			"level": "WARN", "msg": "circuit breaker opened, calls are rejected",
			"operation": operation, "open_for_ms": float64(10000),
		},
		changed(breaker.HalfOpen),
		changed(breaker.Closed),
	}, got)
}
