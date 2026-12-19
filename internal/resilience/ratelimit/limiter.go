package ratelimit

import (
	"context"
	"errors"
	"log/slog"
	"math"
	"sync"
	"time"
)

var ErrDeadline = errors.New("token would arrive after the deadline")

type Limiter struct {
	operation string
	metrics   decisionMetrics
	log       *slog.Logger
	now       func() time.Time
	after     func(time.Duration) <-chan time.Time

	mu     sync.Mutex
	rate   float64
	burst  float64
	tokens float64
	last   time.Time
}

func New(
	rps float64,
	burst int,
	operation string,
	metrics decisionMetrics,
	log *slog.Logger,
	now func() time.Time,
	after func(time.Duration) <-chan time.Time,
) *Limiter {
	return &Limiter{
		operation: operation, metrics: metrics, log: log, now: now, after: after,
		rate: rps, burst: float64(burst), tokens: float64(burst), last: now(),
	}
}

func (l *Limiter) Wait(ctx context.Context) error {
	wait := l.reserve()
	if wait == 0 {
		l.metrics.Allowed(ctx, l.operation)
		return nil
	}
	l.metrics.Throttled(ctx, l.operation)
	l.log.WarnContext(ctx, "rate limit reached", "operation", l.operation, "wait_ms", wait.Milliseconds())
	if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) < wait {
		l.cancel()
		return ErrDeadline
	}
	select {
	case <-ctx.Done():
		l.cancel()
		return ctx.Err()
	case <-l.after(wait):
		return nil
	}
}

func (l *Limiter) reserve() time.Duration {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	if now.After(l.last) {
		l.tokens = min(l.burst, l.tokens+now.Sub(l.last).Seconds()*l.rate)
		l.last = now
	}
	l.tokens--
	if l.tokens >= 0 {
		return 0
	}
	return time.Duration(math.Ceil(-l.tokens / l.rate * float64(time.Second)))
}

func (l *Limiter) cancel() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.tokens = min(l.burst, l.tokens+1)
}
