//go:build integration

package kafka

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/betharch/TripGo/internal/config"
)

const brokerTimeout = 30 * time.Second

func brokers(t *testing.T) []string {
	t.Helper()
	raw := os.Getenv("BROKER_BROKERS")
	require.NotEmpty(t, raw, "BROKER_BROKERS is not set: run tripgoctl environment start")
	return strings.Split(raw, ",")
}

func newAdmin(t *testing.T) *kadm.Client {
	t.Helper()
	client, err := kgo.NewClient(kgo.SeedBrokers(brokers(t)...))
	require.NoError(t, err)
	admin := kadm.NewClient(client)
	t.Cleanup(admin.Close)
	return admin
}

func groupState(t *testing.T, admin *kadm.Client, group string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), brokerTimeout)
	defer cancel()
	described, err := admin.DescribeGroups(ctx, group)
	require.NoError(t, err)
	return described[group].State
}

func newTopic(t *testing.T, partitions int32) string {
	t.Helper()
	admin := newAdmin(t)

	topic := "test." + uuid.NewString()
	ctx, cancel := context.WithTimeout(t.Context(), brokerTimeout)
	defer cancel()
	_, err := admin.CreateTopic(ctx, partitions, 1, nil, topic)
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), brokerTimeout)
		defer cancel()
		_, err := admin.DeleteTopic(ctx, topic)
		assert.NoError(t, err)
	})
	return topic
}

func liveProbe(t *testing.T, topic, group string) probe {
	t.Helper()
	return newProbe(t, config.Broker{
		Brokers:        brokers(t),
		CommandsTopic:  topic,
		Group:          group,
		RequestTimeout: brokerTimeout,
	})
}

func newGroup() string {
	return "test-" + uuid.NewString()
}

func publish(t *testing.T, client *Client, topic, key, value string) {
	t.Helper()
	require.NoError(t, client.Produce(t.Context(), &kgo.Record{Topic: topic, Key: []byte(key), Value: []byte(value)}))
}

func read(t *testing.T, client *Client, count int) [][]*kgo.Record {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), brokerTimeout)
	defer cancel()
	var polls [][]*kgo.Record
	for got := 0; got < count; {
		partitions, err := client.Poll(ctx)
		require.NoError(t, err)
		for _, records := range partitions {
			got += len(records)
		}
		polls = append(polls, partitions...)
	}
	return polls
}

func lag(t *testing.T, client *Client) int64 {
	t.Helper()
	messages, err := client.Lag(t.Context())
	require.NoError(t, err)
	return messages
}

func TestRecordsArriveInPartitionOrderAndLagFollowsCommits(t *testing.T) {
	topic := newTopic(t, 3)
	p := liveProbe(t, topic, newGroup())
	keys := []string{"driver-a", "driver-b", "driver-c"}
	for i, value := range []string{"1", "2", "3", "4", "5", "6"} {
		publish(t, p.client, topic, keys[i%len(keys)], value)
	}

	polls := read(t, p.client, 6)

	valuesByKey := make(map[string]string)
	partitionOfKey := make(map[string]int32)
	for _, records := range polls {
		for i, r := range records {
			assert.Equal(t, topic, r.Topic)
			assert.Equal(t, records[0].Partition, r.Partition)
			assert.Equal(t, records[0].Offset+int64(i), r.Offset)
			valuesByKey[string(r.Key)] += string(r.Value)
			if partition, seen := partitionOfKey[string(r.Key)]; seen {
				assert.Equal(t, partition, r.Partition)
			}
			partitionOfKey[string(r.Key)] = r.Partition
		}
	}
	assert.Equal(t, map[string]string{"driver-a": "14", "driver-b": "25", "driver-c": "36"}, valuesByKey)

	assert.Equal(t, int64(6), lag(t, p.client))
	committed := int64(0)
	for _, records := range polls {
		for _, r := range records {
			require.NoError(t, p.client.Commit(t.Context(), r))
			committed++
			assert.Equal(t, 6-committed, lag(t, p.client))
		}
	}
}

func TestOnlyCommittedRecordsAreNotDeliveredToTheNextMember(t *testing.T) {
	topic := newTopic(t, 1)
	group := newGroup()
	first := liveProbe(t, topic, group)
	publish(t, first.client, topic, "driver-a", "committed")
	publish(t, first.client, topic, "driver-a", "polled")
	polls := read(t, first.client, 2)
	require.NoError(t, first.client.Commit(t.Context(), polls[0][0]))
	publish(t, first.client, topic, "driver-a", "polled later")
	read(t, first.client, 1)
	closeClient(t, first.client)

	second := liveProbe(t, topic, group)
	again := read(t, second.client, 1)

	assert.Equal(t, "polled", string(again[0][0].Value))
	assert.Equal(t, int64(1), again[0][0].Offset)
	assert.Equal(t, int64(2), lag(t, second.client))
}

func TestCloseReturnsAfterLeavingTheGroup(t *testing.T) {
	topic := newTopic(t, 1)
	group := newGroup()
	admin := newAdmin(t)
	p := liveProbe(t, topic, group)
	publish(t, p.client, topic, "driver-a", "any")
	polls := read(t, p.client, 1)
	require.NoError(t, p.client.Commit(t.Context(), polls[0][0]))
	require.Equal(t, "Stable", groupState(t, admin, group))

	closeClient(t, p.client)

	assert.Equal(t, "Empty", groupState(t, admin, group))
}

func TestNewGroupReadsRecordsPublishedBeforeItJoined(t *testing.T) {
	topic := newTopic(t, 1)
	publisher := liveProbe(t, topic, newGroup())
	publish(t, publisher.client, topic, "driver-a", "first")
	publish(t, publisher.client, topic, "driver-a", "second")

	late := liveProbe(t, topic, newGroup())
	polls := read(t, late.client, 2)

	var values []string
	for _, records := range polls {
		for _, r := range records {
			values = append(values, string(r.Value))
		}
	}
	assert.Equal(t, []string{"first", "second"}, values)
	assert.Equal(t, int64(0), polls[0][0].Offset)
}

func TestProduceDeliversRecordWithItsSpanContextAndDuration(t *testing.T) {
	topic := newTopic(t, 1)
	p := liveProbe(t, topic, newGroup())
	ctx, parent := p.tracer.Start(t.Context(), "finish")
	headers := []kgo.RecordHeader{header(typeHeader, "trip.completed")}

	err := p.client.Produce(ctx, &kgo.Record{Topic: topic, Key: []byte("trip"), Value: []byte(`{"a":1}`), Headers: headers})

	require.NoError(t, err)
	polls := read(t, p.client, 1)
	got := polls[0][0]
	assert.Equal(t, "trip", string(got.Key))
	assert.JSONEq(t, `{"a":1}`, string(got.Value))

	ended := p.spans.Ended()
	require.Len(t, ended, 1)
	span := ended[0]
	assert.Equal(t, []kgo.RecordHeader{
		header(typeHeader, "trip.completed"),
		header(traceHeader, traceparent(span.SpanContext())),
	}, got.Headers)
	assert.Equal(t, "publish "+topic, span.Name())
	assert.Equal(t, trace.SpanKindProducer, span.SpanKind())
	assert.Equal(t, parent.SpanContext().SpanID(), span.Parent().SpanID())
	assert.Equal(t, codes.Unset, span.Status().Code)

	points := publishDurations(t, p.reader)
	require.Len(t, points, 1)
	assert.Equal(t, uint64(1), points[0].Count)
	assert.Equal(t, attribute.NewSet(attribute.String("messaging.destination.name", topic)), points[0].Attributes)
}
