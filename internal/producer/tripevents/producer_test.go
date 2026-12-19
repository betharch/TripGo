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
	outbox   *Mockoutbox
	metrics  *MockeventMetrics
	producer *tripevents.Producer
}

func newDeps(t *testing.T) deps {
	ctrl := gomock.NewController(t)
	d := deps{broker: NewMockbroker(ctrl), outbox: NewMockoutbox(ctrl), metrics: NewMockeventMetrics(ctrl)}
	d.producer = tripevents.New(d.broker, d.outbox, d.metrics, eventsTopic, func() time.Time { return now })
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

func (d deps) saved(ctx context.Context, into *[]model.OutboxEvent) *gomock.Call {
	return d.outbox.EXPECT().SaveOutboxEvent(ctx, gomock.Any()).
		DoAndReturn(func(_ context.Context, e model.OutboxEvent) error {
			*into = append(*into, e)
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

func eventIDInBody(t *testing.T, payload []byte) string {
	t.Helper()
	var body struct {
		EventID string `json:"event_id"`
	}
	require.NoError(t, json.Unmarshal(payload, &body))
	return body.EventID
}

func TestTripCompletedRecordsContractEventInOutbox(t *testing.T) {
	d := newDeps(t)
	ctx := requestContext(t)
	var events []model.OutboxEvent
	d.saved(ctx, &events)

	err := d.producer.TripCompleted(ctx, finishedTrip())

	require.NoError(t, err)
	require.Len(t, events, 1)
	event := events[0]
	eventID := eventIDInBody(t, event.Payload)
	assert.Equal(t, event.ID.String(), eventID)
	assert.Equal(t, "trip", event.AggregateType)
	assert.Equal(t, tripID, event.AggregateID)
	assert.Equal(t, eventType, event.EventType)
	assert.Zero(t, event.Attempts)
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
	}`, string(event.Payload))
}

func TestEveryEventGetsItsOwnID(t *testing.T) {
	d := newDeps(t)
	ctx := requestContext(t)
	var events []model.OutboxEvent
	d.saved(ctx, &events).Times(2)

	require.NoError(t, d.producer.TripCompleted(ctx, finishedTrip()))
	require.NoError(t, d.producer.TripCompleted(ctx, finishedTrip()))

	require.Len(t, events, 2)
	assert.NotEqual(t, events[0].ID, events[1].ID)
}

func TestTripCompletedFailsWhenOutboxFails(t *testing.T) {
	d := newDeps(t)
	ctx := requestContext(t)
	dbErr := errors.New("insert outbox event: connection refused")
	d.outbox.EXPECT().SaveOutboxEvent(ctx, gomock.Any()).Return(dbErr)

	err := d.producer.TripCompleted(ctx, finishedTrip())

	require.ErrorIs(t, err, dbErr)
	assert.EqualError(t, err, "record trip.completed for trip 1f0a9c62-4a1c-4f2e-9d33-2a4bb0f0b111: "+
		"insert outbox event: connection refused")
}

func TestTripCompletedDoesNotRecordUnfinishedTrip(t *testing.T) {
	d := newDeps(t)
	unfinished := finishedTrip()
	unfinished.FinishedAt = nil

	err := d.producer.TripCompleted(requestContext(t), unfinished)

	require.ErrorContains(t, err, "trip has no finish time")
}

func TestTripCompletedDoesNotRecordEventItCannotEncode(t *testing.T) {
	d := newDeps(t)
	beyondJSON := time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)
	trip := finishedTrip()
	trip.FinishedAt = &beyondJSON

	err := d.producer.TripCompleted(requestContext(t), trip)

	require.ErrorContains(t, err, "encode event")
}

func storedEvent() model.OutboxEvent {
	return model.OutboxEvent{
		ID:            uuid.MustParse("9f1d2c8e-4b3a-4c1f-8e2d-77c0b5a1e934"),
		AggregateType: "trip",
		AggregateID:   tripID,
		EventType:     eventType,
		Payload:       []byte(`{"event_id": "9f1d2c8e-4b3a-4c1f-8e2d-77c0b5a1e934", "event_type": "trip.completed"}`),
		Attempts:      2,
	}
}

func TestPublishSendsStoredEventAsContractRecord(t *testing.T) {
	d := newDeps(t)
	ctx := requestContext(t)
	var records []*kgo.Record
	gomock.InOrder(
		d.broker.EXPECT().Produce(ctx, gomock.Any()).DoAndReturn(func(_ context.Context, r *kgo.Record) error {
			records = append(records, r)
			return nil
		}),
		d.metrics.EXPECT().EventPublished(ctx, eventType),
	)
	event := storedEvent()

	require.NoError(t, d.producer.Publish(ctx, event))

	require.Len(t, records, 1)
	record := records[0]
	assert.Equal(t, eventsTopic, record.Topic)
	assert.Equal(t, tripID.String(), string(record.Key))
	assert.Equal(t, event.Payload, record.Value)
	assert.Len(t, record.Headers, 3)
	assert.Equal(t, map[string]string{
		"event_type":   eventType,
		"event_id":     "9f1d2c8e-4b3a-4c1f-8e2d-77c0b5a1e934",
		"content-type": "application/json",
	}, headers(record))
}

func TestPublishCountsFailedAttempt(t *testing.T) {
	d := newDeps(t)
	ctx := requestContext(t)
	brokerErr := errors.New("publish to trip.events.test: context deadline exceeded")
	gomock.InOrder(
		d.broker.EXPECT().Produce(ctx, gomock.Any()).Return(brokerErr),
		d.metrics.EXPECT().EventPublishFailed(ctx, eventType),
	)

	err := d.producer.Publish(ctx, storedEvent())

	require.ErrorIs(t, err, brokerErr)
	assert.EqualError(t, err, "publish trip.completed 9f1d2c8e-4b3a-4c1f-8e2d-77c0b5a1e934: "+
		"publish to trip.events.test: context deadline exceeded")
}
