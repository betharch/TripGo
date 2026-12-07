package tripevents_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.uber.org/mock/gomock"

	"github.com/betharch/TripGo/internal/model"
	"github.com/betharch/TripGo/internal/producer/tripevents"
)

const (
	eventsTopic = "trip.events.test"
	eventType   = "trip.completed"
)

var (
	tripID   = uuid.MustParse("1f0a9c62-4a1c-4f2e-9d33-2a4bb0f0b111")
	userID   = uuid.MustParse("5cb72c04-7650-45c9-a79b-bcdba0631e0c")
	driverID = uuid.MustParse("8860b315-ec86-42eb-a17c-7c163d721ff5")
	moscow   = time.FixedZone("MSK", 3*60*60)
	now      = time.Date(2026, 8, 24, 15, 18, 0, 250_000_000, moscow)
)

type requestKey struct{}

type deps struct {
	broker   *Mockbroker
	metrics  *MockeventMetrics
	producer *tripevents.Producer
}

func newDeps(t *testing.T) deps {
	ctrl := gomock.NewController(t)
	d := deps{broker: NewMockbroker(ctrl), metrics: NewMockeventMetrics(ctrl)}
	d.producer = tripevents.New(d.broker, d.metrics, eventsTopic, func() time.Time { return now })
	return d
}

func requestContext(t *testing.T) context.Context {
	return context.WithValue(t.Context(), requestKey{}, "request")
}

func finishedTrip() model.Trip {
	finishedAt := time.Date(2026, 8, 24, 15, 18, 0, 123_456_000, moscow)
	return model.Trip{
		ID:         tripID,
		UserID:     userID,
		DriverID:   driverID,
		Start:      model.Point{Latitude: 59.9398, Longitude: 30.3146},
		End:        model.Point{Latitude: 59.9290, Longitude: 30.3626},
		Price:      1450,
		Status:     "completed",
		StartedAt:  time.Date(2026, 8, 24, 15, 0, 0, 0, moscow),
		FinishedAt: &finishedAt,
	}
}

func (d deps) capture(ctx context.Context, into *[]*kgo.Record) *gomock.Call {
	return d.broker.EXPECT().Produce(ctx, gomock.Any()).
		DoAndReturn(func(_ context.Context, record *kgo.Record) error {
			*into = append(*into, record)
			return nil
		})
}

func headers(record *kgo.Record) map[string]string {
	values := make(map[string]string, len(record.Headers))
	for _, h := range record.Headers {
		values[h.Key] = string(h.Value)
	}
	return values
}

func eventIDInBody(t *testing.T, record *kgo.Record) string {
	t.Helper()
	var body struct {
		EventID string `json:"event_id"`
	}
	require.NoError(t, json.Unmarshal(record.Value, &body))
	return body.EventID
}

func TestTripCompletedPublishesContractEvent(t *testing.T) {
	d := newDeps(t)
	ctx := requestContext(t)
	var records []*kgo.Record
	gomock.InOrder(
		d.capture(ctx, &records),
		d.metrics.EXPECT().EventPublished(ctx, eventType),
	)

	err := d.producer.TripCompleted(ctx, finishedTrip())

	require.NoError(t, err)
	require.Len(t, records, 1)
	record := records[0]
	assert.Equal(t, eventsTopic, record.Topic)
	assert.Equal(t, "1f0a9c62-4a1c-4f2e-9d33-2a4bb0f0b111", string(record.Key))
	eventID := eventIDInBody(t, record)
	parsed, err := uuid.Parse(eventID)
	require.NoError(t, err)
	assert.Equal(t, parsed.String(), eventID)
	assert.Len(t, record.Headers, 3)
	assert.Equal(t, map[string]string{
		"event_type":   eventType,
		"event_id":     eventID,
		"content-type": "application/json",
	}, headers(record))
	assert.JSONEq(t, `{
		"event_id": "`+eventID+`",
		"event_type": "trip.completed",
		"trip_id": "1f0a9c62-4a1c-4f2e-9d33-2a4bb0f0b111",
		"user_id": "5cb72c04-7650-45c9-a79b-bcdba0631e0c",
		"driver_id": "8860b315-ec86-42eb-a17c-7c163d721ff5",
		"price": 1450,
		"started_at": "2026-08-24T12:00:00Z",
		"finished_at": "2026-08-24T12:18:00.123456Z",
		"occurred_at": "2026-08-24T12:18:00.25Z"
	}`, string(record.Value))
}

func TestEveryEventGetsItsOwnID(t *testing.T) {
	d := newDeps(t)
	ctx := requestContext(t)
	var records []*kgo.Record
	d.capture(ctx, &records).Times(2)
	d.metrics.EXPECT().EventPublished(ctx, eventType).Times(2)

	require.NoError(t, d.producer.TripCompleted(ctx, finishedTrip()))
	require.NoError(t, d.producer.TripCompleted(ctx, finishedTrip()))

	require.Len(t, records, 2)
	first, second := eventIDInBody(t, records[0]), eventIDInBody(t, records[1])
	assert.NotEqual(t, first, second)
	assert.Equal(t, first, headers(records[0])["event_id"])
	assert.Equal(t, second, headers(records[1])["event_id"])
}

func TestTripCompletedCountsLostEventWhenBrokerFails(t *testing.T) {
	d := newDeps(t)
	ctx := requestContext(t)
	brokerErr := errors.New("publish to trip.events.test: context deadline exceeded")
	gomock.InOrder(
		d.broker.EXPECT().Produce(ctx, gomock.Any()).Return(brokerErr),
		d.metrics.EXPECT().EventLost(ctx, eventType),
	)

	err := d.producer.TripCompleted(ctx, finishedTrip())

	require.ErrorIs(t, err, brokerErr)
	assert.EqualError(t, err, "publish trip.completed for trip 1f0a9c62-4a1c-4f2e-9d33-2a4bb0f0b111: "+
		"publish to trip.events.test: context deadline exceeded")
}

func TestTripCompletedDoesNotPublishUnfinishedTrip(t *testing.T) {
	d := newDeps(t)
	ctx := requestContext(t)
	unfinished := finishedTrip()
	unfinished.FinishedAt = nil
	d.metrics.EXPECT().EventLost(ctx, eventType)

	err := d.producer.TripCompleted(ctx, unfinished)

	require.ErrorContains(t, err, "trip has no finish time")
}

func TestTripCompletedDoesNotPublishEventItCannotEncode(t *testing.T) {
	d := newDeps(t)
	ctx := requestContext(t)
	beyondJSON := time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)
	trip := finishedTrip()
	trip.FinishedAt = &beyondJSON
	d.metrics.EXPECT().EventLost(ctx, eventType)

	err := d.producer.TripCompleted(ctx, trip)

	require.ErrorContains(t, err, "encode event")
}
