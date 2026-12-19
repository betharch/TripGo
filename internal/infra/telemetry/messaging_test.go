package telemetry_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/betharch/TripGo/internal/infra/telemetry"
)

const tripCompleted = "trip.completed"

func observeLag(t *testing.T, meter metric.Meter, lag func(context.Context) (int64, bool)) func() error {
	t.Helper()
	stop, err := telemetry.ObserveConsumerLag(meter, lag)
	require.NoError(t, err)
	return stop
}

func sumByEventAndResult(t *testing.T, m metricdata.Metrics) map[string]int64 {
	t.Helper()
	sum, ok := m.Data.(metricdata.Sum[int64])
	require.True(t, ok, "%s is not a counter", m.Name)
	assert.True(t, sum.IsMonotonic)
	values := make(map[string]int64, len(sum.DataPoints))
	for _, p := range sum.DataPoints {
		eventType, _ := p.Attributes.Value("event_type")
		values[eventType.AsString()+" "+result(p.Attributes)] = p.Value
	}
	return values
}

func TestMessagingMetricsMatchCatalog(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	meter := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("test")
	m, err := telemetry.NewMessagingMetrics(t.Context(), meter, tripCompleted)
	require.NoError(t, err)
	observeLag(t, meter, func(context.Context) (int64, bool) { return 12, true })

	m.EventPublished(t.Context(), tripCompleted)
	m.EventPublished(t.Context(), tripCompleted)
	m.EventPublishFailed(t.Context(), tripCompleted)
	m.CommandProcessed(t.Context())
	m.CommandProcessed(t.Context())
	m.CommandProcessed(t.Context())
	m.CommandDuplicate(t.Context())
	m.CommandDuplicate(t.Context())
	m.CommandDeadLettered(t.Context())

	got := collect(t, reader)
	assert.Len(t, got, 3)
	assert.Equal(t, map[string]int64{"trip.completed ok": 2, "trip.completed error": 1},
		sumByEventAndResult(t, got["tripgo.events.published"]))
	assert.Equal(t, map[string]int64{"ok": 3, duplicate: 2, "dlq": 1},
		sumByResult(t, got["tripgo.commands.consumed"]))
	lag := got["tripgo.consumer.lag"]
	assert.Equal(t, int64(12), gaugeValue(t, lag))
	gauge, ok := lag.Data.(metricdata.Gauge[int64])
	require.True(t, ok)
	assert.Zero(t, gauge.DataPoints[0].Attributes.Len())
	assert.Equal(t, "{event}", got["tripgo.events.published"].Unit)
	assert.Equal(t, "{command}", got["tripgo.commands.consumed"].Unit)
	assert.Equal(t, "{message}", lag.Unit)
}

func TestMessagingSeriesExistBeforeFirstMessage(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	meter := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("test")
	_, err := telemetry.NewMessagingMetrics(t.Context(), meter, tripCompleted)
	require.NoError(t, err)

	got := collect(t, reader)

	assert.Equal(t, map[string]int64{"trip.completed ok": 0, "trip.completed error": 0},
		sumByEventAndResult(t, got["tripgo.events.published"]))
	assert.Equal(t, map[string]int64{"ok": 0, duplicate: 0, "dlq": 0},
		sumByResult(t, got["tripgo.commands.consumed"]))
}

func TestUnknownConsumerLagIsNotReportedAndKeepsOtherMetrics(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	meter := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("test")
	_, err := telemetry.NewMessagingMetrics(t.Context(), meter, tripCompleted)
	require.NoError(t, err)
	known := true
	observeLag(t, meter, func(context.Context) (int64, bool) { return 99, known })
	require.Contains(t, collect(t, reader), "tripgo.consumer.lag")

	known = false
	got := collect(t, reader)

	assert.NotContains(t, got, "tripgo.consumer.lag")
	assert.Contains(t, got, "tripgo.commands.consumed")
	assert.Contains(t, got, "tripgo.events.published")
}

func TestConsumerLagIsReadOnEveryCollectionWithItsContext(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	meter := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("test")
	type collection struct{}
	ctx := context.WithValue(t.Context(), collection{}, "collect")
	current := int64(5)
	observeLag(t, meter, func(got context.Context) (int64, bool) {
		assert.Equal(t, "collect", got.Value(collection{}))
		assert.Equal(t, ctx.Done(), got.Done())
		return current, true
	})

	var first, second metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(ctx, &first))
	current = 0
	require.NoError(t, reader.Collect(ctx, &second))

	assert.Equal(t, int64(5), gaugeValue(t, first.ScopeMetrics[0].Metrics[0]))
	assert.Equal(t, int64(0), gaugeValue(t, second.ScopeMetrics[0].Metrics[0]))
}

func TestConsumerLagIsNotReadAfterObservationStopped(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	meter := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("test")
	_, err := telemetry.NewMessagingMetrics(t.Context(), meter, tripCompleted)
	require.NoError(t, err)
	reads := 0
	stop := observeLag(t, meter, func(context.Context) (int64, bool) {
		reads++
		return 3, true
	})
	require.Contains(t, collect(t, reader), "tripgo.consumer.lag")

	require.NoError(t, stop())
	got := collect(t, reader)

	assert.Equal(t, 1, reads)
	assert.NotContains(t, got, "tripgo.consumer.lag")
	assert.Contains(t, got, "tripgo.commands.consumed")
}
