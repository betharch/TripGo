//go:generate go tool mockgen -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}_test
package tripcommands

import (
	"context"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/betharch/TripGo/internal/model"
)

type (
	broker interface {
		Poll(ctx context.Context) ([][]*kgo.Record, error)
		Commit(ctx context.Context, record *kgo.Record) error
		Produce(ctx context.Context, record *kgo.Record) error
	}

	usecase interface {
		CreateByCommand(ctx context.Context, commandID uuid.UUID, in model.NewTrip) (bool, error)
	}

	commandMetrics interface {
		CommandProcessed(ctx context.Context)
		CommandDuplicate(ctx context.Context)
		CommandDeadLettered(ctx context.Context)
	}
)
