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

const (
	TripCompletedType = "trip.completed"
	tripAggregate     = "trip"
)

var errNotFinished = errors.New("trip has no finish time")

type Producer struct {
	broker  broker
	outbox  outbox
	metrics eventMetrics
	topic   string
	now     func() time.Time
}

func New(b broker, o outbox, metrics eventMetrics, topic string, now func() time.Time) *Producer {
	return &Producer{broker: b, outbox: o, metrics: metrics, topic: topic, now: now}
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
	event, err := p.tripCompletedEvent(t)
	if err == nil {
		err = p.outbox.SaveOutboxEvent(ctx, event)
	}
	if err != nil {
		return fmt.Errorf("record %s for trip %s: %w", TripCompletedType, t.ID, err)
	}
	return nil
}

func (p *Producer) Publish(ctx context.Context, e model.OutboxEvent) error {
	err := p.broker.Produce(ctx, &kgo.Record{
		Topic: p.topic,
		Key:   []byte(e.AggregateID.String()),
		Value: e.Payload,
		Headers: []kgo.RecordHeader{
			{Key: "event_type", Value: []byte(e.EventType)},
			{Key: "event_id", Value: []byte(e.ID.String())},
			{Key: "content-type", Value: []byte("application/json")},
		},
	})
	if err != nil {
		p.metrics.EventPublishFailed(ctx, e.EventType)
		return fmt.Errorf("publish %s %s: %w", e.EventType, e.ID, err)
	}
	p.metrics.EventPublished(ctx, e.EventType)
	return nil
}

func (p *Producer) tripCompletedEvent(t model.Trip) (model.OutboxEvent, error) {
	if t.FinishedAt == nil {
		return model.OutboxEvent{}, errNotFinished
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
		return model.OutboxEvent{}, fmt.Errorf("encode event: %w", err)
	}
	return model.OutboxEvent{
		ID:            event.EventID,
		AggregateType: tripAggregate,
		AggregateID:   t.ID,
		EventType:     TripCompletedType,
		Payload:       body,
	}, nil
}
