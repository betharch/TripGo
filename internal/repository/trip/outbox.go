package trip

import (
	"context"
	"fmt"
	"time"

	sq "github.com/Masterminds/squirrel"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/betharch/TripGo/internal/model"
)

const noEarlierPending = `NOT EXISTS (SELECT 1 FROM outbox_events earlier
	WHERE earlier.aggregate_id = e.aggregate_id AND earlier.published_at IS NULL AND earlier.created_at < e.created_at)`

func (r *Repo) SaveOutboxEvent(ctx context.Context, e model.OutboxEvent) error {
	query, args, err := psql.Insert("outbox_events").
		Columns("id", "aggregate_type", "aggregate_id", "event_type", "payload").
		Values(e.ID, e.AggregateType, e.AggregateID, e.EventType, e.Payload).
		ToSql()
	if err != nil {
		return fmt.Errorf("build insert outbox event query: %w", err)
	}

	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	if _, err := r.db(ctx).Exec(ctx, query, args...); err != nil {
		return fmt.Errorf("insert outbox event: %w", err)
	}
	return nil
}

func (r *Repo) LockPendingOutbox(ctx context.Context, limit int) ([]model.OutboxEvent, error) {
	query, args, err := psql.Select("id", "aggregate_type", "aggregate_id", "event_type", "payload", "attempts").
		From("outbox_events e").
		Where("published_at IS NULL").
		Where("next_attempt_at <= now()").
		Where(noEarlierPending).
		OrderBy("next_attempt_at", "created_at").
		Suffix("LIMIT ? FOR UPDATE SKIP LOCKED", limit).
		ToSql()
	if err != nil {
		return nil, fmt.Errorf("build select pending outbox query: %w", err)
	}

	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	rows, err := r.db(ctx).Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("select pending outbox events: %w", err)
	}
	events, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (model.OutboxEvent, error) {
		var e model.OutboxEvent
		err := row.Scan(&e.ID, &e.AggregateType, &e.AggregateID, &e.EventType, &e.Payload, &e.Attempts)
		return e, err
	})
	if err != nil {
		return nil, fmt.Errorf("read pending outbox events: %w", err)
	}
	return events, nil
}

func (r *Repo) MarkOutboxPublished(ctx context.Context, id uuid.UUID) error {
	return r.updateOutbox(ctx, "mark outbox event published",
		psql.Update("outbox_events").Set("published_at", sq.Expr("now()")).Where(sq.Eq{"id": id}))
}

func (r *Repo) MarkOutboxFailed(ctx context.Context, id uuid.UUID, lastError string, retryIn time.Duration) error {
	return r.updateOutbox(ctx, "mark outbox event failed",
		psql.Update("outbox_events").
			Set("attempts", sq.Expr("attempts + 1")).
			Set("last_error", lastError).
			Set("next_attempt_at", sq.Expr("now() + ?::interval", retryIn)).
			Where(sq.Eq{"id": id}))
}

func (r *Repo) updateOutbox(ctx context.Context, action string, builder sq.UpdateBuilder) error {
	query, args, err := builder.ToSql()
	if err != nil {
		return fmt.Errorf("%s: build query: %w", action, err)
	}

	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	if _, err := r.db(ctx).Exec(ctx, query, args...); err != nil {
		return fmt.Errorf("%s: %w", action, err)
	}
	return nil
}

func (r *Repo) OutboxBacklog(ctx context.Context) (int64, time.Duration, error) {
	query, args, err := psql.Select("count(*)", "COALESCE(EXTRACT(EPOCH FROM now() - min(created_at)), 0)").
		From("outbox_events").
		Where("published_at IS NULL").
		ToSql()
	if err != nil {
		return 0, 0, fmt.Errorf("build outbox backlog query: %w", err)
	}

	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	var (
		pending int64
		age     float64
	)
	if err := r.db(ctx).QueryRow(ctx, query, args...).Scan(&pending, &age); err != nil {
		return 0, 0, fmt.Errorf("select outbox backlog: %w", err)
	}
	return pending, time.Duration(age * float64(time.Second)), nil
}
