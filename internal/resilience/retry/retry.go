package retry

import (
	"context"
	"log/slog"
	"math"
	"time"
)

type Policy struct {
	MaxAttempts int
	Initial     time.Duration
	Max         time.Duration
	Multiplier  float64
	Jitter      float64
}

func (p Policy) Delay(retry int, random float64) time.Duration {
	base := min(float64(p.Initial)*math.Pow(p.Multiplier, float64(retry)), float64(p.Max))
	return time.Duration(min(base*(1+p.Jitter*(2*random-1)), float64(p.Max)))
}

type Retrier struct {
	policy    Policy
	operation string
	metrics   attemptMetrics
	log       *slog.Logger
	after     func(time.Duration) <-chan time.Time
	random    func() float64
}

func New(
	policy Policy,
	operation string,
	metrics attemptMetrics,
	log *slog.Logger,
	after func(time.Duration) <-chan time.Time,
	random func() float64,
) *Retrier {
	return &Retrier{policy: policy, operation: operation, metrics: metrics, log: log, after: after, random: random}
}

func (r *Retrier) Do(ctx context.Context, call func(context.Context) error, retryable func(error) (bool, time.Duration)) error {
	for attempt := 1; ; attempt++ {
		err := call(ctx)
		if err == nil {
			if attempt > 1 {
				r.metrics.RetrySucceeded(ctx, r.operation)
			}
			return nil
		}
		again, delay := retryable(err)
		if !again {
			return err
		}
		if attempt >= r.policy.MaxAttempts {
			r.metrics.RetryExhausted(ctx, r.operation)
			return err
		}
		if delay <= 0 {
			delay = r.policy.Delay(attempt-1, r.random())
		}
		if !fits(ctx, delay) {
			r.metrics.RetryExhausted(ctx, r.operation)
			return err
		}
		r.metrics.Retried(ctx, r.operation)
		r.log.WarnContext(ctx, "outbound call failed, retrying",
			"operation", r.operation, "attempt", attempt, "delay_ms", delay.Milliseconds(), "error", err)
		select {
		case <-ctx.Done():
			return err
		case <-r.after(delay):
		}
	}
}

func fits(ctx context.Context, delay time.Duration) bool {
	if ctx.Err() != nil {
		return false
	}
	deadline, ok := ctx.Deadline()
	return !ok || time.Until(deadline) > delay
}
