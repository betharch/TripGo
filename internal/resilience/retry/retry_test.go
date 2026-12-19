package retry_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/betharch/TripGo/internal/resilience/retry"
)

const (
	operation   = "push.request_position"
	waitTimeout = 5 * time.Second
)

var (
	policy = retry.Policy{
		MaxAttempts: 3,
		Initial:     100 * time.Millisecond,
		Max:         2 * time.Second,
		Multiplier:  2,
		Jitter:      0.2,
	}
	errTemporary = errors.New("temporary failure")
	errPermanent = errors.New("permanent failure")
)

type pauses struct {
	requested []time.Duration
}

func (p *pauses) after(d time.Duration) <-chan time.Time {
	p.requested = append(p.requested, d)
	ready := make(chan time.Time, 1)
	ready <- time.Time{}
	return ready
}

func middle() float64 { return 0.5 }

func newRetrier(t *testing.T, policy retry.Policy, after func(time.Duration) <-chan time.Time) (*retry.Retrier, *MockattemptMetrics) {
	t.Helper()
	metrics := NewMockattemptMetrics(gomock.NewController(t))
	return retry.New(policy, operation, metrics, slog.New(slog.DiscardHandler), after, middle), metrics
}

func temporaryOnly(err error) (bool, time.Duration) {
	return errors.Is(err, errTemporary), 0
}

func failFirst(n int, err error, calls *int) func(context.Context) error {
	return func(context.Context) error {
		*calls++
		if *calls <= n {
			return err
		}
		return nil
	}
}

func TestDelayGrowsExponentiallyUpToMax(t *testing.T) {
	want := []time.Duration{
		100 * time.Millisecond, 200 * time.Millisecond, 400 * time.Millisecond, 800 * time.Millisecond,
		1600 * time.Millisecond, 2 * time.Second, 2 * time.Second,
	}
	for n, delay := range want {
		assert.Equal(t, delay, policy.Delay(n, 0.5), "retry %d", n)
	}
}

func TestDelayJitterStaysWithinCorridor(t *testing.T) {
	for n := range 8 {
		base := min(float64(policy.Initial)*math.Pow(policy.Multiplier, float64(n)), float64(policy.Max))
		low := time.Duration(base * (1 - policy.Jitter))
		high := min(time.Duration(base*(1+policy.Jitter)), policy.Max)
		for _, random := range []float64{0, 0.1, 0.5, 0.9, math.Nextafter(1, 0)} {
			delay := policy.Delay(n, random)
			assert.GreaterOrEqual(t, delay, low, "retry %d, random %v", n, random)
			assert.LessOrEqual(t, delay, high, "retry %d, random %v", n, random)
		}
		assert.Less(t, policy.Delay(n, 0), policy.Delay(n, 0.9), "retry %d", n)
	}
}

func TestDelayStaysAtMaxForLargeRetryNumbers(t *testing.T) {
	assert.Equal(t, policy.Max, policy.Delay(5000, 0.5))
}

func TestDoRetriesTemporaryErrorUntilSuccess(t *testing.T) {
	var p pauses
	r, metrics := newRetrier(t, policy, p.after)
	gomock.InOrder(
		metrics.EXPECT().Retried(gomock.Any(), operation).Times(2),
		metrics.EXPECT().RetrySucceeded(gomock.Any(), operation),
	)
	calls := 0

	err := r.Do(t.Context(), failFirst(2, errTemporary, &calls), temporaryOnly)

	require.NoError(t, err)
	assert.Equal(t, 3, calls)
	assert.Equal(t, []time.Duration{100 * time.Millisecond, 200 * time.Millisecond}, p.requested)
}

func TestDoCountsNothingWhenFirstCallSucceeds(t *testing.T) {
	var p pauses
	r, _ := newRetrier(t, policy, p.after)
	calls := 0

	require.NoError(t, r.Do(t.Context(), failFirst(0, errTemporary, &calls), temporaryOnly))

	assert.Equal(t, 1, calls)
	assert.Empty(t, p.requested)
}

func TestDoDoesNotRetryPermanentError(t *testing.T) {
	var p pauses
	r, _ := newRetrier(t, policy, p.after)
	calls := 0

	err := r.Do(t.Context(), failFirst(1, errPermanent, &calls), temporaryOnly)

	require.ErrorIs(t, err, errPermanent)
	assert.Equal(t, 1, calls)
	assert.Empty(t, p.requested)
}

func TestDoStopsAfterMaxAttempts(t *testing.T) {
	var p pauses
	r, metrics := newRetrier(t, policy, p.after)
	gomock.InOrder(
		metrics.EXPECT().Retried(gomock.Any(), operation).Times(2),
		metrics.EXPECT().RetryExhausted(gomock.Any(), operation),
	)
	calls := 0

	err := r.Do(t.Context(), failFirst(math.MaxInt, errTemporary, &calls), temporaryOnly)

	require.ErrorIs(t, err, errTemporary)
	assert.Equal(t, policy.MaxAttempts, calls)
	assert.Equal(t, []time.Duration{100 * time.Millisecond, 200 * time.Millisecond}, p.requested)
}

func TestDoUsesDelayTheServerAskedFor(t *testing.T) {
	var p pauses
	r, metrics := newRetrier(t, policy, p.after)
	gomock.InOrder(
		metrics.EXPECT().Retried(gomock.Any(), operation),
		metrics.EXPECT().RetrySucceeded(gomock.Any(), operation),
	)
	calls := 0

	err := r.Do(t.Context(), failFirst(1, errTemporary, &calls), func(error) (bool, time.Duration) {
		return true, 5 * time.Second
	})

	require.NoError(t, err)
	assert.Equal(t, []time.Duration{5 * time.Second}, p.requested)
}

func TestDoGivesUpWhenPauseDoesNotFitBudget(t *testing.T) {
	tests := []struct {
		name      string
		policy    retry.Policy
		retryable func(error) (bool, time.Duration)
	}{
		{
			name:      "own backoff",
			policy:    retry.Policy{MaxAttempts: 3, Initial: 2 * time.Hour, Max: 2 * time.Hour, Multiplier: 2, Jitter: 0.2},
			retryable: temporaryOnly,
		},
		{
			name:      "server delay",
			policy:    policy,
			retryable: func(error) (bool, time.Duration) { return true, 2 * time.Hour },
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var p pauses
			r, metrics := newRetrier(t, tt.policy, p.after)
			metrics.EXPECT().RetryExhausted(gomock.Any(), operation)
			ctx, cancel := context.WithTimeout(t.Context(), time.Hour)
			defer cancel()
			calls := 0

			err := r.Do(ctx, failFirst(math.MaxInt, errTemporary, &calls), tt.retryable)

			require.ErrorIs(t, err, errTemporary)
			assert.Equal(t, 1, calls)
			assert.Empty(t, p.requested)
		})
	}
}

func TestDoGivesUpWhenContextEndsDuringCall(t *testing.T) {
	var p pauses
	r, metrics := newRetrier(t, policy, p.after)
	metrics.EXPECT().RetryExhausted(gomock.Any(), operation)
	ctx, cancel := context.WithCancel(t.Context())
	calls := 0

	err := r.Do(ctx, func(context.Context) error {
		calls++
		cancel()
		return errTemporary
	}, temporaryOnly)

	require.ErrorIs(t, err, errTemporary)
	assert.Equal(t, 1, calls)
	assert.Empty(t, p.requested)
}

func TestDoStopsWaitingWhenContextIsCancelled(t *testing.T) {
	waiting := make(chan struct{})
	r, metrics := newRetrier(t, policy, func(time.Duration) <-chan time.Time {
		close(waiting)
		return nil
	})
	metrics.EXPECT().Retried(gomock.Any(), operation)
	ctx, cancel := context.WithCancel(t.Context())
	calls := 0
	done := make(chan error, 1)

	go func() { done <- r.Do(ctx, failFirst(math.MaxInt, errTemporary, &calls), temporaryOnly) }()
	receive(t, waiting, "retrier did not start waiting")
	cancel()

	require.ErrorIs(t, receive(t, done, "retrier did not stop"), errTemporary)
	assert.Equal(t, 1, calls)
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

func TestDoLogsEveryRetry(t *testing.T) {
	var (
		p    pauses
		logs bytes.Buffer
	)
	metrics := NewMockattemptMetrics(gomock.NewController(t))
	metrics.EXPECT().Retried(gomock.Any(), operation).Times(2)
	metrics.EXPECT().RetrySucceeded(gomock.Any(), operation)
	r := retry.New(policy, operation, metrics, slog.New(slog.NewJSONHandler(&logs, nil)), p.after, middle)
	calls := 0

	require.NoError(t, r.Do(t.Context(), failFirst(2, errTemporary, &calls), temporaryOnly))

	var got []map[string]any
	for line := range strings.Lines(logs.String()) {
		var record map[string]any
		require.NoError(t, json.Unmarshal([]byte(line), &record))
		delete(record, "time")
		got = append(got, record)
	}
	want := make([]map[string]any, 0, 2)
	for attempt, delay := range []float64{100, 200} {
		want = append(want, map[string]any{
			"level": "WARN", "msg": "outbound call failed, retrying", "operation": operation,
			"attempt": float64(attempt + 1), "delay_ms": delay, "error": errTemporary.Error(),
		})
	}
	assert.Equal(t, want, got)
}
