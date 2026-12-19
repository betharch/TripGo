package telemetry_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/betharch/TripGo/internal/infra/telemetry"
)

func TestOutboxMetricsMatchCatalog(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	meter := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("test")
	m, err := telemetry.NewOutboxMetrics(t.Context(), meter)
	require.NoError(t, err)

	m.OutboxPublished(t.Context())
	m.OutboxPublished(t.Context())
	m.OutboxPublishFailed(t.Context())
	m.OutboxBacklog(t.Context(), 3, 90*time.Second)
	m.OutboxBacklog(t.Context(), 0, 0)

	got := collect(t, reader)
	assert.Len(t, got, 3)
	assert.Equal(t, map[string]int64{"ok": 2, "error": 1}, sumByResult(t, got["tripgo.outbox.published"]))
	assert.Equal(t, int64(0), gaugeValue(t, got["tripgo.outbox.pending"]))
	age, ok := got["tripgo.outbox.age"].Data.(metricdata.Histogram[float64])
	require.True(t, ok, "tripgo.outbox.age is not a histogram")
	require.Len(t, age.DataPoints, 1)
	assert.Equal(t, uint64(1), age.DataPoints[0].Count)
	assert.InDelta(t, 90.0, age.DataPoints[0].Sum, 1e-9)
	assert.Equal(t, "{event}", got["tripgo.outbox.published"].Unit)
	assert.Equal(t, "{event}", got["tripgo.outbox.pending"].Unit)
	assert.Equal(t, "s", got["tripgo.outbox.age"].Unit)
}

func TestOutboxSeriesExistBeforeFirstPoll(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	meter := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("test")
	_, err := telemetry.NewOutboxMetrics(t.Context(), meter)
	require.NoError(t, err)

	got := collect(t, reader)

	assert.Equal(t, map[string]int64{"ok": 0, "error": 0}, sumByResult(t, got["tripgo.outbox.published"]))
	assert.Equal(t, int64(0), gaugeValue(t, got["tripgo.outbox.pending"]))
}
