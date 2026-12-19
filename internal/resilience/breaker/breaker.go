package breaker

import (
	"context"
	"log/slog"
	"sync"
	"time"
)

type State string

const (
	Closed   State = "closed"
	Open     State = "open"
	HalfOpen State = "half-open"
)

type Outcome int

const (
	Success Outcome = iota
	Failure
	Ignored
)

type Config struct {
	FailureThreshold int
	OpenTimeout      time.Duration
	SuccessThreshold int
}

type Breaker struct {
	cfg       Config
	operation string
	metrics   transitionMetrics
	log       *slog.Logger
	now       func() time.Time

	mu         sync.Mutex
	state      State
	generation uint64
	failures   int
	openedAt   time.Time
	probes     int
	successes  int
}

type Permit struct {
	breaker    *Breaker
	generation uint64
	probe      bool
}

func New(cfg Config, operation string, metrics transitionMetrics, log *slog.Logger, now func() time.Time) *Breaker {
	return &Breaker{cfg: cfg, operation: operation, metrics: metrics, log: log, now: now, state: Closed}
}

func (b *Breaker) Acquire(ctx context.Context) (Permit, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.state == Open && !b.now().Before(b.openedAt.Add(b.cfg.OpenTimeout)) {
		b.moveTo(ctx, HalfOpen)
	}
	switch b.state {
	case Closed:
		return Permit{breaker: b, generation: b.generation}, true
	case HalfOpen:
		if b.probes+b.successes < b.cfg.SuccessThreshold {
			b.probes++
			return Permit{breaker: b, generation: b.generation, probe: true}, true
		}
	}
	return Permit{}, false
}

func (p Permit) Finish(ctx context.Context, outcome Outcome) {
	b := p.breaker
	b.mu.Lock()
	defer b.mu.Unlock()
	if p.generation != b.generation {
		return
	}
	if p.probe {
		b.probes--
	}
	switch {
	case outcome == Ignored:
	case outcome == Failure && p.probe:
		b.moveTo(ctx, Open)
	case outcome == Failure:
		b.failures++
		if b.failures >= b.cfg.FailureThreshold {
			b.moveTo(ctx, Open)
		}
	case p.probe:
		b.successes++
		if b.successes >= b.cfg.SuccessThreshold {
			b.moveTo(ctx, Closed)
		}
	default:
		b.failures = 0
	}
}

func (b *Breaker) moveTo(ctx context.Context, state State) {
	b.state = state
	b.generation++
	b.failures, b.probes, b.successes = 0, 0, 0
	b.metrics.BreakerMoved(ctx, b.operation, string(state))
	if state != Open {
		b.log.InfoContext(ctx, "circuit breaker state changed", "operation", b.operation, "state", string(state))
		return
	}
	b.openedAt = b.now()
	b.log.WarnContext(ctx, "circuit breaker opened, calls are rejected",
		"operation", b.operation, "open_for_ms", b.cfg.OpenTimeout.Milliseconds())
}
