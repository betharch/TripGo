package telemetry

import (
	"context"
	"fmt"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

const eventTypeKey = "event_type"

var (
	resultOK  = metric.WithAttributes(attribute.String(resultKey, "ok"))
	resultDLQ = metric.WithAttributes(attribute.String(resultKey, "dlq"))
)

type MessagingMetrics struct {
	published metric.Int64Counter
	consumed  metric.Int64Counter
}

func NewMessagingMetrics(ctx context.Context, meter metric.Meter, eventTypes ...string) (*MessagingMetrics, error) {
	published, err := meter.Int64Counter("tripgo.events.published",
		metric.WithUnit("{event}"), metric.WithDescription("Outcome of publish attempts; a failed attempt stays in the outbox and is retried."))
	if err != nil {
		return nil, fmt.Errorf("create tripgo.events.published: %w", err)
	}
	consumed, err := meter.Int64Counter("tripgo.commands.consumed",
		metric.WithUnit("{command}"), metric.WithDescription("Outcome of processing commands."))
	if err != nil {
		return nil, fmt.Errorf("create tripgo.commands.consumed: %w", err)
	}

	for _, eventType := range eventTypes {
		published.Add(ctx, 0, eventPublished(eventType))
		published.Add(ctx, 0, eventLost(eventType))
	}
	for _, result := range []metric.MeasurementOption{resultOK, resultDuplicate, resultDLQ} {
		consumed.Add(ctx, 0, result)
	}
	return &MessagingMetrics{published: published, consumed: consumed}, nil
}

func ObserveConsumerLag(meter metric.Meter, lag func(context.Context) (int64, bool)) (func() error, error) {
	gauge, err := meter.Int64ObservableGauge("tripgo.consumer.lag",
		metric.WithUnit("{message}"), metric.WithDescription("Number of messages the consumer group has not committed."))
	if err != nil {
		return nil, fmt.Errorf("create tripgo.consumer.lag: %w", err)
	}
	observation, err := meter.RegisterCallback(func(ctx context.Context, o metric.Observer) error {
		if messages, known := lag(ctx); known {
			o.ObserveInt64(gauge, messages)
		}
		return nil
	}, gauge)
	if err != nil {
		return nil, fmt.Errorf("observe tripgo.consumer.lag: %w", err)
	}
	return observation.Unregister, nil
}

func eventPublished(eventType string) metric.MeasurementOption {
	return metric.WithAttributes(attribute.String(eventTypeKey, eventType), attribute.String(resultKey, "ok"))
}

func eventLost(eventType string) metric.MeasurementOption {
	return metric.WithAttributes(attribute.String(eventTypeKey, eventType), attribute.String(resultKey, "error"))
}

func (m *MessagingMetrics) EventPublished(ctx context.Context, eventType string) {
	m.published.Add(ctx, 1, eventPublished(eventType))
}

func (m *MessagingMetrics) EventPublishFailed(ctx context.Context, eventType string) {
	m.published.Add(ctx, 1, eventLost(eventType))
}

func (m *MessagingMetrics) CommandProcessed(ctx context.Context) {
	m.consumed.Add(ctx, 1, resultOK)
}

func (m *MessagingMetrics) CommandDuplicate(ctx context.Context) {
	m.consumed.Add(ctx, 1, resultDuplicate)
}

func (m *MessagingMetrics) CommandDeadLettered(ctx context.Context) {
	m.consumed.Add(ctx, 1, resultDLQ)
}
