package tripcommands

import (
	"errors"
	"slices"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/betharch/TripGo/internal/domain/trip"
)

const (
	reasonInvalidJSON = "invalid_json"
	reasonValidation  = "validation"
	reasonDriverBusy  = "driver_busy"
	reasonInternal    = "internal"
)

func reasonOf(cause error) string {
	var invalid *trip.ValidationError
	switch {
	case errors.Is(cause, errInvalidJSON):
		return reasonInvalidJSON
	case errors.As(cause, &invalid):
		return reasonValidation
	case errors.Is(cause, trip.ErrDriverBusy):
		return reasonDriverBusy
	default:
		return reasonInternal
	}
}

func dlqRecord(topic string, record *kgo.Record, cause error, occurredAt time.Time) *kgo.Record {
	return &kgo.Record{
		Topic: topic,
		Key:   record.Key,
		Value: record.Value,
		Headers: append(slices.Clone(record.Headers),
			kgo.RecordHeader{Key: "dlq.reason", Value: []byte(reasonOf(cause))},
			kgo.RecordHeader{Key: "dlq.error", Value: []byte(cause.Error())},
			kgo.RecordHeader{Key: "dlq.original_topic", Value: []byte(record.Topic)},
			kgo.RecordHeader{Key: "dlq.original_partition", Value: []byte(strconv.FormatInt(int64(record.Partition), 10))},
			kgo.RecordHeader{Key: "dlq.original_offset", Value: []byte(strconv.FormatInt(record.Offset, 10))},
			kgo.RecordHeader{Key: "dlq.occurred_at", Value: []byte(occurredAt.UTC().Format(time.RFC3339Nano))},
		),
	}
}
