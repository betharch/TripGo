package tripcommands

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
	"go.opentelemetry.io/otel/trace"
)

type Consumer struct {
	broker   broker
	trips    usecase
	metrics  commandMetrics
	tracer   trace.Tracer
	prop     propagation.TextMapPropagator
	log      *slog.Logger
	now      func() time.Time
	dlqTopic string
}

func New(
	b broker,
	trips usecase,
	metrics commandMetrics,
	tracer trace.Tracer,
	prop propagation.TextMapPropagator,
	log *slog.Logger,
	now func() time.Time,
	dlqTopic string,
) *Consumer {
	return &Consumer{
		broker: b, trips: trips, metrics: metrics, tracer: tracer, prop: prop,
		log: log, now: now, dlqTopic: dlqTopic,
	}
}

func (c *Consumer) Run(ctx, polling context.Context) error {
	c.log.InfoContext(ctx, "command consumer started")
	err := c.consume(ctx, polling)
	c.log.InfoContext(ctx, "command consumer stopped")
	return err
}

func (c *Consumer) consume(ctx, polling context.Context) error {
	for polling.Err() == nil {
		partitions, err := c.broker.Poll(polling)
		if err != nil && polling.Err() == nil {
			c.log.WarnContext(ctx, "command poll failed", "error", err)
		}
		if err := c.handle(ctx, polling, partitions); err != nil {
			return err
		}
	}
	return nil
}

func (c *Consumer) handle(ctx, polling context.Context, partitions [][]*kgo.Record) error {
	errs := make([]error, len(partitions))
	var handlers sync.WaitGroup
	for i, records := range partitions {
		handlers.Go(func() { errs[i] = c.handlePartition(ctx, polling, records) })
	}
	handlers.Wait()
	return errors.Join(errs...)
}

func (c *Consumer) handlePartition(ctx, polling context.Context, records []*kgo.Record) error {
	for _, record := range records {
		if polling.Err() != nil {
			return nil
		}
		if err := c.handleRecord(ctx, record); err != nil {
			return err
		}
	}
	return nil
}

func (c *Consumer) handleRecord(ctx context.Context, record *kgo.Record) error {
	ctx = c.prop.Extract(ctx, headersOf(record))
	ctx, span := c.tracer.Start(ctx, "process "+record.Topic,
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(semconv.MessagingSystemKafka, semconv.MessagingOperationName("process"),
			semconv.MessagingOperationTypeProcess, semconv.MessagingDestinationName(record.Topic),
			semconv.MessagingDestinationPartitionID(strconv.FormatInt(int64(record.Partition), 10)),
			semconv.MessagingKafkaOffset(int(record.Offset))))
	defer span.End()

	if err := c.process(ctx, record); err != nil {
		if ctx.Err() != nil {
			return nil
		}
		span.SetStatus(codes.Error, err.Error())
		if err := c.deadLetter(ctx, record, err); err != nil {
			return err
		}
	}
	if err := c.broker.Commit(ctx, record); err != nil {
		c.log.WarnContext(ctx, "command offset commit failed",
			"partition", record.Partition, "offset", record.Offset, "error", err)
	}
	return nil
}

func (c *Consumer) process(ctx context.Context, record *kgo.Record) error {
	commandID, in, err := decode(record.Value)
	if err != nil {
		return err
	}
	created, err := c.trips.CreateByCommand(ctx, commandID, in)
	if err != nil {
		return err
	}
	if created {
		c.metrics.CommandProcessed(ctx)
		return nil
	}
	c.metrics.CommandDuplicate(ctx)
	c.log.InfoContext(ctx, "repeated command skipped",
		"command_id", commandID.String(), "partition", record.Partition, "offset", record.Offset)
	return nil
}

func (c *Consumer) deadLetter(ctx context.Context, record *kgo.Record, cause error) error {
	if err := c.broker.Produce(ctx, dlqRecord(c.dlqTopic, record, cause, c.now())); err != nil {
		c.log.ErrorContext(ctx, "command dlq publish failed",
			"partition", record.Partition, "offset", record.Offset, "error", err)
		return fmt.Errorf("dead-letter %s[%d] offset %d: %w", record.Topic, record.Partition, record.Offset, err)
	}
	c.metrics.CommandDeadLettered(ctx)
	c.log.ErrorContext(ctx, "command sent to dlq",
		"partition", record.Partition, "offset", record.Offset, "reason", reasonOf(cause), "error", cause)
	return nil
}

func headersOf(record *kgo.Record) propagation.MapCarrier {
	headers := make(propagation.MapCarrier, len(record.Headers))
	for _, header := range record.Headers {
		headers[header.Key] = string(header.Value)
	}
	return headers
}
