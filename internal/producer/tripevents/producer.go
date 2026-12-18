package tripevents

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/betharch/TripGo/internal/model"
)

const TripCompletedType = "trip.completed"

var errNotFinished = errors.New("trip has no finish time")

type Producer struct {
	broker  broker
	metrics eventMetrics
	topic   string
	now     func() time.Time
}

func New(b broker, metrics eventMetrics, topic string, now func() time.Time) *Producer {
	return &Producer{broker: b, metrics: metrics, topic: topic, now: now}
}

type tripCompleted struct {
	EventID    uuid.UUID `json:"event_id"`
	EventType  string    `json:"event_type"`
	TripID     uuid.UUID `json:"trip_id"`
	UserID     uuid.UUID `json:"user_id"`
	DriverID   uuid.UUID `json:"driver_id"`
	Price      int64     `json:"price"`
	StartedAt  time.Time `json:"started_at"`
	FinishedAt time.Time `json:"finished_at"`
	OccurredAt time.Time `json:"occurred_at"`
}

func (p *Producer) TripCompleted(ctx context.Context, t model.Trip) error {
	record, err := p.tripCompletedRecord(t)
	if err == nil {
		err = p.broker.Produce(ctx, record)
	}
	if err != nil {
		p.metrics.EventLost(ctx, TripCompletedType)
		return fmt.Errorf("publish %s for trip %s: %w", TripCompletedType, t.ID, err)
	}
	p.metrics.EventPublished(ctx, TripCompletedType)
	return nil
}

func (p *Producer) tripCompletedRecord(t model.Trip) (*kgo.Record, error) {
	if t.FinishedAt == nil {
		return nil, errNotFinished
	}
	event := tripCompleted{
		EventID:    uuid.New(),
		EventType:  TripCompletedType,
		TripID:     t.ID,
		UserID:     t.UserID,
		DriverID:   t.DriverID,
		Price:      t.Price,
		StartedAt:  t.StartedAt.UTC(),
		FinishedAt: t.FinishedAt.UTC(),
		OccurredAt: p.now().UTC(),
	}
	body, err := json.Marshal(event)
	if err != nil {
		return nil, fmt.Errorf("encode event: %w", err)
	}
	return &kgo.Record{
		Topic: p.topic,
		Key:   []byte(t.ID.String()),
		Value: body,
		Headers: []kgo.RecordHeader{
			{Key: "event_type", Value: []byte(TripCompletedType)},
			{Key: "event_id", Value: []byte(event.EventID.String())},
			{Key: "content-type", Value: []byte("application/json")},
		},
	}, nil
}
