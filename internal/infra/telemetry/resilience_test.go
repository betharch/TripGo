package telemetry_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/betharch/TripGo/internal/infra/telemetry"
)

const pushOperation = "push.request_position"

func sumByOperationAnd(t *testing.T, m metricdata.Metrics, key attribute.Key) map[string]int64 {
	t.Helper()
	sum, ok := m.Data.(metricdata.Sum[int64])
	require.True(t, ok, "%s is not a counter", m.Name)
	assert.True(t, sum.IsMonotonic)
	values := make(map[string]int64, len(sum.DataPoints))
	for _, p := range sum.DataPoints {
		operation, _ := p.Attributes.Value("operation")
		value, _ := p.Attributes.Value(key)
		values[operation.AsString()+" "+value.AsString()] = p.Value
	}
	return values
}

func TestResilienceMetricsMatchCatalog(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	meter := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("test")
	m, err := telemetry.NewResilienceMetrics(t.Context(), meter, pushOperation)
	require.NoError(t, err)

	m.Retried(t.Context(), pushOperation)
	m.Retried(t.Context(), pushOperation)
	m.RetrySucceeded(t.Context(), pushOperation)
	m.RetryExhausted(t.Context(), pushOperation)
	m.Allowed(t.Context(), pushOperation)
	m.Allowed(t.Context(), pushOperation)
	m.Throttled(t.Context(), pushOperation)
	m.BreakerMoved(t.Context(), pushOperation, "open")
	m.BreakerMoved(t.Context(), pushOperation, "half-open")

	got := collect(t, reader)
	assert.Len(t, got, 3)
	assert.Equal(t, map[string]int64{
		pushOperation + " retry": 2, pushOperation + " success": 1, pushOperation + " exhausted": 1,
	}, sumByOperationAnd(t, got["tripgo.retry.attempts"], "outcome"))
	assert.Equal(t, map[string]int64{pushOperation + " allowed": 2, pushOperation + " throttled": 1},
		sumByOperationAnd(t, got["tripgo.ratelimit.decisions"], "result"))
	assert.Equal(t, map[string]int64{
		pushOperation + " open": 1, pushOperation + " half-open": 1, pushOperation + " closed": 0,
	}, sumByOperationAnd(t, got["tripgo.circuitbreaker.transitions"], "state"))
	assert.Equal(t, "{attempt}", got["tripgo.retry.attempts"].Unit)
	assert.Equal(t, "{call}", got["tripgo.ratelimit.decisions"].Unit)
	assert.Equal(t, "{transition}", got["tripgo.circuitbreaker.transitions"].Unit)
}

func TestResilienceSeriesExistBeforeFirstCall(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	meter := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("test")
	_, err := telemetry.NewResilienceMetrics(t.Context(), meter, pushOperation)
	require.NoError(t, err)

	got := collect(t, reader)

	assert.Equal(t, map[string]int64{
		pushOperation + " retry": 0, pushOperation + " success": 0, pushOperation + " exhausted": 0,
	}, sumByOperationAnd(t, got["tripgo.retry.attempts"], "outcome"))
	assert.Equal(t, map[string]int64{pushOperation + " allowed": 0, pushOperation + " throttled": 0},
		sumByOperationAnd(t, got["tripgo.ratelimit.decisions"], "result"))
	assert.Equal(t, map[string]int64{
		pushOperation + " open": 0, pushOperation + " half-open": 0, pushOperation + " closed": 0,
	}, sumByOperationAnd(t, got["tripgo.circuitbreaker.transitions"], "state"))
}
