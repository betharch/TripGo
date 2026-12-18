//go:generate go tool mockgen -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}_test
package tripevents

import (
	"context"

	"github.com/twmb/franz-go/pkg/kgo"
)

type (
	broker interface {
		Produce(ctx context.Context, record *kgo.Record) error
	}

	eventMetrics interface {
		EventPublished(ctx context.Context, eventType string)
		EventLost(ctx context.Context, eventType string)
	}
)
