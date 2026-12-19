package tripcommands

import (
	"context"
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
	pause    func(retry int) <-chan time.Time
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
	pause func(retry int) <-chan time.Time,
	dlqTopic string,
) *Consumer {
	return &Consumer{
		broker: b, trips: trips, metrics: metrics, tracer: tracer, prop: prop,
		log: log, now: now, pause: pause, dlqTopic: dlqTopic,
	}
}

func (c *Consumer) Run(ctx, polling context.Context) {
	c.log.InfoContext(ctx, "command consumer started")
	for polling.Err() == nil {
		partitions, err := c.broker.Poll(polling)
		if err != nil && polling.Err() == nil {
			c.log.WarnContext(ctx, "command poll failed", "error", err)
		}
		c.handle(ctx, polling, partitions)
	}
	c.log.InfoContext(ctx, "command consumer stopped")
}

func (c *Consumer) handle(ctx, polling context.Context, partitions [][]*kgo.Record) {
	var handlers sync.WaitGroup
	for _, records := range partitions {
		handlers.Go(func() { c.handlePartition(ctx, polling, records) })
	}
	handlers.Wait()
}

func (c *Consumer) handlePartition(ctx, polling context.Context, records []*kgo.Record) {
	for _, record := range records {
		if polling.Err() != nil {
			return
		}
		c.handleRecord(ctx, polling, record)
	}
}

func (c *Consumer) handleRecord(ctx, polling context.Context, record *kgo.Record) {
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
			return
		}
		span.SetStatus(codes.Error, err.Error())
		if !c.deadLetter(ctx, polling, record, err) {
			return
		}
	}
	if err := c.broker.Commit(ctx, record); err != nil {
		c.log.WarnContext(ctx, "command offset commit failed",
			"partition", record.Partition, "offset", record.Offset, "error", err)
	}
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

func (c *Consumer) deadLetter(ctx, polling context.Context, record *kgo.Record, cause error) bool {
	for retry := 0; ; retry++ {
		err := c.broker.Produce(ctx, dlqRecord(c.dlqTopic, record, cause, c.now()))
		if err == nil {
			c.metrics.CommandDeadLettered(ctx)
			c.log.ErrorContext(ctx, "command sent to dlq",
				"partition", record.Partition, "offset", record.Offset, "reason", reasonOf(cause), "error", cause)
			return true
		}
		if ctx.Err() != nil {
			return false
		}
		c.log.WarnContext(ctx, "command dlq publish failed",
			"partition", record.Partition, "offset", record.Offset, "error", err)
		select {
		case <-polling.Done():
			return false
		case <-c.pause(retry):
		}
	}
}

func headersOf(record *kgo.Record) propagation.MapCarrier {
	headers := make(propagation.MapCarrier, len(record.Headers))
	for _, header := range record.Headers {
		headers[header.Key] = string(header.Value)
	}
	return headers
}
