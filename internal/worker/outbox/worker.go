package outbox

import (
	"context"
	"log/slog"
	"time"
)

type Worker struct {
	tx        txManager
	events    pendingEvents
	publisher publisher
	metrics   outboxMetrics
	tick      ticker
	log       *slog.Logger
	retryIn   func(attempts int) time.Duration
	batchSize int
}

func New(
	tx txManager,
	events pendingEvents,
	p publisher,
	m outboxMetrics,
	tick ticker,
	log *slog.Logger,
	retryIn func(attempts int) time.Duration,
	batchSize int,
) *Worker {
	return &Worker{
		tx: tx, events: events, publisher: p, metrics: m, tick: tick, log: log,
		retryIn: retryIn, batchSize: batchSize,
	}
}

func (w *Worker) Run(ctx, ticking context.Context) {
	w.log.InfoContext(ctx, "outbox publisher started", "batch_size", w.batchSize)
	defer w.tick.Stop()
	for {
		select {
		case <-ticking.Done():
			w.log.InfoContext(ctx, "outbox publisher stopped")
			return
		case <-w.tick.C():
			w.publishPending(ctx)
		}
	}
}

func (w *Worker) publishPending(ctx context.Context) {
	if err := w.tx.Do(ctx, w.publishBatch); err != nil {
		if ctx.Err() == nil {
			w.log.ErrorContext(ctx, "outbox batch failed", "error", err)
		}
		return
	}
	pending, oldest, err := w.events.OutboxBacklog(ctx)
	if err != nil {
		if ctx.Err() == nil {
			w.log.WarnContext(ctx, "outbox backlog is unknown", "error", err)
		}
		return
	}
	w.metrics.OutboxBacklog(ctx, pending, oldest)
}

func (w *Worker) publishBatch(ctx context.Context) error {
	events, err := w.events.LockPendingOutbox(ctx, w.batchSize)
	if err != nil {
		return err
	}
	for _, e := range events {
		if err := w.publisher.Publish(ctx, e); err != nil {
			if ctx.Err() != nil {
				return err
			}
			w.metrics.OutboxPublishFailed(ctx)
			w.log.WarnContext(ctx, "outbox event publish failed, will retry",
				"event_id", e.ID.String(), "attempts", e.Attempts+1, "error", err)
			return w.events.MarkOutboxFailed(ctx, e.ID, err.Error(), w.retryIn(e.Attempts))
		}
		if err := w.events.MarkOutboxPublished(ctx, e.ID); err != nil {
			return err
		}
		w.metrics.OutboxPublished(ctx)
	}
	return nil
}
