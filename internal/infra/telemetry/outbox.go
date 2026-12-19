package telemetry

import (
	"context"
	"fmt"
	"time"

	"go.opentelemetry.io/otel/metric"
)

type OutboxMetrics struct {
	pending   metric.Int64Gauge
	published metric.Int64Counter
	age       metric.Float64Histogram
}

func NewOutboxMetrics(ctx context.Context, meter metric.Meter) (*OutboxMetrics, error) {
	pending, err := meter.Int64Gauge("tripgo.outbox.pending",
		metric.WithUnit("{event}"), metric.WithDescription("Number of events waiting in the outbox."))
	if err != nil {
		return nil, fmt.Errorf("create tripgo.outbox.pending: %w", err)
	}
	published, err := meter.Int64Counter("tripgo.outbox.published",
		metric.WithUnit("{event}"), metric.WithDescription("Outcome of publishing events from the outbox."))
	if err != nil {
		return nil, fmt.Errorf("create tripgo.outbox.published: %w", err)
	}
	age, err := meter.Float64Histogram("tripgo.outbox.age",
		metric.WithUnit("s"), metric.WithDescription("Age of the oldest unpublished event, recorded on every poll while the outbox is not empty."),
		metric.WithExplicitBucketBoundaries(1, 2, 5, 10, 30, 60, 120, 300, 600, 1800, 3600))
	if err != nil {
		return nil, fmt.Errorf("create tripgo.outbox.age: %w", err)
	}

	pending.Record(ctx, 0)
	for _, result := range []metric.MeasurementOption{resultOK, resultError} {
		published.Add(ctx, 0, result)
	}
	return &OutboxMetrics{pending: pending, published: published, age: age}, nil
}

func (m *OutboxMetrics) OutboxPublished(ctx context.Context) {
	m.published.Add(ctx, 1, resultOK)
}

func (m *OutboxMetrics) OutboxPublishFailed(ctx context.Context) {
	m.published.Add(ctx, 1, resultError)
}

func (m *OutboxMetrics) OutboxBacklog(ctx context.Context, pending int64, oldest time.Duration) {
	m.pending.Record(ctx, pending)
	if pending > 0 {
		m.age.Record(ctx, oldest.Seconds())
	}
}
