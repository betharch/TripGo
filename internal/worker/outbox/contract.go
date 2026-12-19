//go:generate go tool mockgen -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}_test
package outbox

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/betharch/TripGo/internal/model"
)

type (
	pendingEvents interface {
		LockPendingOutbox(ctx context.Context, limit int) ([]model.OutboxEvent, error)
		MarkOutboxPublished(ctx context.Context, id uuid.UUID) error
		MarkOutboxFailed(ctx context.Context, id uuid.UUID, lastError string, retryIn time.Duration) error
		OutboxBacklog(ctx context.Context) (int64, time.Duration, error)
	}

	txManager interface {
		Do(ctx context.Context, fn func(ctx context.Context) error) error
	}

	publisher interface {
		Publish(ctx context.Context, e model.OutboxEvent) error
	}

	outboxMetrics interface {
		OutboxPublished(ctx context.Context)
		OutboxPublishFailed(ctx context.Context)
		OutboxBacklog(ctx context.Context, pending int64, oldest time.Duration)
	}

	ticker interface {
		C() <-chan time.Time
		Stop()
	}
)
