//go:generate go tool mockgen -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}_test
package tripevents

import (
	"context"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/betharch/TripGo/internal/model"
)

type (
	broker interface {
		Produce(ctx context.Context, record *kgo.Record) error
	}

	outbox interface {
		SaveOutboxEvent(ctx context.Context, e model.OutboxEvent) error
	}

	eventMetrics interface {
		EventPublished(ctx context.Context, eventType string)
		EventPublishFailed(ctx context.Context, eventType string)
	}
)
