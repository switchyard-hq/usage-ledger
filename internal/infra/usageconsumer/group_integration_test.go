//go:build integration

package usageconsumer

import (
	"context"
	"testing"
	"time"

	"github.com/hammadallauddin/go-service-kit/containertest"
	"github.com/hammadallauddin/go-service-kit/kafka"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
)

// TestJoinGroup_ResumesFromTheCommittedOffset: a new group reads from the
// topic's start; after a restart it carries on after the last committed record.
func TestJoinGroup_ResumesFromTheCommittedOffset(t *testing.T) {
	t.Parallel()
	broker, err := containertest.StartKafka(t.Context(), 0)
	require.NoError(t, err)
	t.Cleanup(func() { _ = broker.Stop(context.WithoutCancel(t.Context())) })
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	brokers := []string{broker.Addr}
	producer, err := kafka.NewProducer(ctx, brokers, "llm-gateway")
	require.NoError(t, err)
	t.Cleanup(producer.Close)
	require.NoError(t, kafka.EnsureTopic(ctx, producer, kafka.Topic{Name: Topic, Partitions: 1, Replicas: 1}))
	for _, value := range []string{"one", "two"} {
		require.NoError(t, producer.ProduceSync(ctx, &kgo.Record{Topic: Topic, Value: []byte(value)}).FirstErr())
	}

	beforeRestart, err := JoinGroup(ctx, brokers, "usage-ledger")
	require.NoError(t, err)
	var read []*kgo.Record
	for len(read) < 2 {
		fetches := beforeRestart.PollFetches(ctx)
		require.NoError(t, fetches.Err())
		read = append(read, fetches.Records()...)
	}
	assert.Equal(t, "one", string(read[0].Value), "a new group starts at the topic's start")
	require.NoError(t, beforeRestart.CommitRecords(ctx, read[0])) // only the first is done
	beforeRestart.Close()

	afterRestart, err := JoinGroup(ctx, brokers, "usage-ledger")
	require.NoError(t, err)
	t.Cleanup(afterRestart.Close)
	fetches := afterRestart.PollFetches(ctx)
	require.NoError(t, fetches.Err())
	require.NotEmpty(t, fetches.Records())
	assert.Equal(t, "two", string(fetches.Records()[0].Value), "resumes after the committed record")
}
