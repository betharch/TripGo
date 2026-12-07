package kafka

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
	"go.opentelemetry.io/otel/trace"

	"github.com/betharch/TripGo/internal/config"
)

const scope = "github.com/betharch/TripGo/internal/infra/kafka"

type Client struct {
	client   *kgo.Client
	admin    *kadm.Client
	group    string
	timeout  time.Duration
	tracer   trace.Tracer
	prop     propagation.TextMapPropagator
	duration metric.Float64Histogram
}

func New(
	cfg config.Broker, tp trace.TracerProvider, mp metric.MeterProvider, prop propagation.TextMapPropagator,
) (*Client, error) {
	duration, err := mp.Meter(scope).Float64Histogram("messaging.publish.duration",
		metric.WithUnit("s"), metric.WithDescription("Duration of publishing a message to a topic."),
		metric.WithExplicitBucketBoundaries(0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1, 2.5, 5, 7.5, 10))
	if err != nil {
		return nil, fmt.Errorf("create messaging.publish.duration: %w", err)
	}
	client, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ConsumerGroup(cfg.Group),
		kgo.ConsumeTopics(cfg.CommandsTopic),
		kgo.DisableAutoCommit(),
		kgo.ProducerLinger(0),
	)
	if err != nil {
		return nil, fmt.Errorf("create broker client: %w", err)
	}
	return &Client{
		client:   client,
		admin:    kadm.NewClient(client),
		group:    cfg.Group,
		timeout:  cfg.RequestTimeout,
		tracer:   tp.Tracer(scope),
		prop:     prop,
		duration: duration,
	}, nil
}

func (c *Client) Produce(ctx context.Context, record *kgo.Record) error {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	destination := semconv.MessagingDestinationName(record.Topic)
	ctx, span := c.tracer.Start(ctx, "publish "+record.Topic,
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(semconv.MessagingSystemKafka, semconv.MessagingOperationName("publish"),
			semconv.MessagingOperationTypeSend, destination))
	defer span.End()
	c.prop.Inject(ctx, headerCarrier{record})
	started := time.Now()

	acked := make(chan error, 1)
	c.client.Produce(ctx, record, func(_ *kgo.Record, err error) { acked <- err })
	var err error
	select {
	case err = <-acked:
	case <-ctx.Done():
		err = ctx.Err()
	}

	c.duration.Record(ctx, time.Since(started).Seconds(), metric.WithAttributes(destination))
	if err != nil {
		span.SetStatus(codes.Error, err.Error())
		return fmt.Errorf("publish to %s: %w", record.Topic, err)
	}
	return nil
}

func (c *Client) Poll(ctx context.Context) ([][]*kgo.Record, error) {
	fetches := c.client.PollFetches(ctx)
	return recordsByPartition(fetches), fetchError(fetches)
}

func recordsByPartition(fetches kgo.Fetches) [][]*kgo.Record {
	var partitions [][]*kgo.Record
	fetches.EachPartition(func(p kgo.FetchTopicPartition) {
		if len(p.Records) == 0 {
			return
		}
		for i, records := range partitions {
			if records[0].Topic == p.Topic && records[0].Partition == p.Partition {
				partitions[i] = append(records, p.Records...)
				return
			}
		}
		partitions = append(partitions, slices.Clone(p.Records))
	})
	return partitions
}

func fetchError(fetches kgo.Fetches) error {
	var errs []error
	fetches.EachError(func(topic string, partition int32, err error) {
		if topic == "" {
			errs = append(errs, err)
			return
		}
		errs = append(errs, fmt.Errorf("fetch %s[%d]: %w", topic, partition, err))
	})
	return errors.Join(errs...)
}

func (c *Client) Commit(ctx context.Context, record *kgo.Record) error {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	if err := c.client.CommitRecords(ctx, record); err != nil {
		return fmt.Errorf("commit %s[%d] offset %d: %w", record.Topic, record.Partition, record.Offset, err)
	}
	return nil
}

func (c *Client) Lag(ctx context.Context) (int64, error) {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	lags, err := c.admin.Lag(ctx, c.group)
	if err != nil {
		return 0, fmt.Errorf("describe consumer group %s: %w", c.group, err)
	}
	return totalLag(lags[c.group])
}

func totalLag(group kadm.DescribedGroupLag) (int64, error) {
	if err := group.Error(); err != nil {
		return 0, fmt.Errorf("describe consumer group %s: %w", group.Group, err)
	}
	var total int64
	for _, partitions := range group.Lag {
		for _, partition := range partitions {
			if partition.Err != nil {
				return 0, fmt.Errorf("lag of %s[%d]: %w", partition.Topic, partition.Partition, partition.Err)
			}
			total += partition.Lag
		}
	}
	return total, nil
}

func (c *Client) Close(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	return closeWithin(ctx, c.client.Close)
}

func closeWithin(ctx context.Context, closeClient func()) error {
	closed := make(chan struct{})
	go func() {
		defer close(closed)
		closeClient()
	}()
	select {
	case <-closed:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("close broker client: %w", ctx.Err())
	}
}
