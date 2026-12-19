package telemetry

import (
	"context"
	"fmt"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

const (
	operationKey = "operation"
	outcomeKey   = "outcome"
	stateKey     = "state"
)

type ResilienceMetrics struct {
	retries     metric.Int64Counter
	decisions   metric.Int64Counter
	transitions metric.Int64Counter
}

func NewResilienceMetrics(ctx context.Context, meter metric.Meter, operations ...string) (*ResilienceMetrics, error) {
	retries, err := meter.Int64Counter("tripgo.retry.attempts",
		metric.WithUnit("{attempt}"), metric.WithDescription("Retries of outbound calls and how retried calls ended."))
	if err != nil {
		return nil, fmt.Errorf("create tripgo.retry.attempts: %w", err)
	}
	decisions, err := meter.Int64Counter("tripgo.ratelimit.decisions",
		metric.WithUnit("{call}"), metric.WithDescription("Calls the rate limiter let through at once or held back."))
	if err != nil {
		return nil, fmt.Errorf("create tripgo.ratelimit.decisions: %w", err)
	}
	transitions, err := meter.Int64Counter("tripgo.circuitbreaker.transitions",
		metric.WithUnit("{transition}"), metric.WithDescription("Circuit breaker state changes by the state entered."))
	if err != nil {
		return nil, fmt.Errorf("create tripgo.circuitbreaker.transitions: %w", err)
	}

	for _, operation := range operations {
		for _, outcome := range []string{"retry", "success", "exhausted"} {
			retries.Add(ctx, 0, labels(operation, outcomeKey, outcome))
		}
		for _, result := range []string{"allowed", "throttled"} {
			decisions.Add(ctx, 0, labels(operation, resultKey, result))
		}
		for _, state := range []string{"open", "half-open", "closed"} {
			transitions.Add(ctx, 0, labels(operation, stateKey, state))
		}
	}
	return &ResilienceMetrics{retries: retries, decisions: decisions, transitions: transitions}, nil
}

func labels(operation, key, value string) metric.MeasurementOption {
	return metric.WithAttributes(attribute.String(operationKey, operation), attribute.String(key, value))
}

func (m *ResilienceMetrics) Retried(ctx context.Context, operation string) {
	m.retries.Add(ctx, 1, labels(operation, outcomeKey, "retry"))
}

func (m *ResilienceMetrics) RetrySucceeded(ctx context.Context, operation string) {
	m.retries.Add(ctx, 1, labels(operation, outcomeKey, "success"))
}

func (m *ResilienceMetrics) RetryExhausted(ctx context.Context, operation string) {
	m.retries.Add(ctx, 1, labels(operation, outcomeKey, "exhausted"))
}

func (m *ResilienceMetrics) Allowed(ctx context.Context, operation string) {
	m.decisions.Add(ctx, 1, labels(operation, resultKey, "allowed"))
}

func (m *ResilienceMetrics) Throttled(ctx context.Context, operation string) {
	m.decisions.Add(ctx, 1, labels(operation, resultKey, "throttled"))
}

func (m *ResilienceMetrics) BreakerMoved(ctx context.Context, operation, state string) {
	m.transitions.Add(ctx, 1, labels(operation, stateKey, state))
}
