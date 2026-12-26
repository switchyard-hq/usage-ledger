//go:build integration

package platform

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/switchyard-hq/usage-ledger/internal/testutil"
)

// broker is the one Kafka broker the package's tests share, each on its
// own topics and groups: brokers booting side by side on a small CI runner
// have crashed on start.
var broker string //nolint:gochecknoglobals // set once by TestMain

func TestMain(m *testing.M) {
	os.Exit(runIntegration(m))
}

func runIntegration(m *testing.M) int {
	ctx := context.Background()
	kafka, err := testutil.StartKafka(ctx, 0)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer func() { _ = kafka.Stop(ctx) }()
	broker = kafka.Broker
	return m.Run()
}

// TestKafka_GroupResumesFromItsCommittedOffset: a group member reads from
// the topic's start; a new member of the same group, after a restart,
// carries on after the last committed record.
func TestKafka_GroupResumesFromItsCommittedOffset(t *testing.T) {
	t.Parallel()
	const topic = "switchyard.group-test.v1"
	publish(t, topic, "one", "two")
	group := KafkaGroup{Name: "switchyard-test", Topic: topic}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	first, err := NewKafkaGroupConsumer(ctx, []string{broker}, "switchyard-test", group)
	require.NoError(t, err)
	var read []*kgo.Record
	for len(read) < 2 {
		fetches := first.PollFetches(ctx)
		require.NoError(t, fetches.Err())
		read = append(read, fetches.Records()...)
	}
	assert.Equal(t, []byte("one"), read[0].Value, "a new group starts at the topic's start")
	require.NoError(t, first.CommitRecords(ctx, read[0])) // only the first is done
	first.Close()

	second, err := NewKafkaGroupConsumer(ctx, []string{broker}, "switchyard-test", group)
	require.NoError(t, err)
	t.Cleanup(second.Close)
	fetches := second.PollFetches(ctx)
	require.NoError(t, fetches.Err())
	require.NotEmpty(t, fetches.Records())
	assert.Equal(t, []byte("two"), fetches.Records()[0].Value, "resumes after the committed record")
}

func TestNewKafkaGroupConsumer_UnreachableBroker(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	_, err := NewKafkaGroupConsumer(ctx, []string{"127.0.0.1:1"}, "switchyard-test", KafkaGroup{Name: "g", Topic: "t"})
	require.Error(t, err)
}

// publish creates topic with one partition and writes values to it in
// order, as llm-gateway's publisher would.
func publish(t *testing.T, topic string, values ...string) {
	t.Helper()
	producer, err := kgo.NewClient(kgo.SeedBrokers(broker))
	require.NoError(t, err)
	t.Cleanup(producer.Close)
	_, err = kadm.NewClient(producer).CreateTopic(t.Context(), 1, 1, nil, topic)
	require.NoError(t, err)
	for _, value := range values {
		require.NoError(t, producer.ProduceSync(t.Context(), &kgo.Record{Topic: topic, Value: []byte(value)}).FirstErr())
	}
}
