package platform

import (
	"context"
	"fmt"

	"github.com/twmb/franz-go/pkg/kgo"
)

// KafkaGroup is a consumer group reading one topic.
type KafkaGroup struct {
	Name  string // the group; its committed offsets outlive the process
	Topic string
}

// NewKafkaGroupConsumer connects a member of group. The group's members
// share the topic's partitions; a new group starts at the topic's start.
// Offsets are committed only by the caller (CommitRecords), after it has
// handled the records. A rebalance can hand a partition to another member
// before the records in hand are committed, so they may be read twice: the
// caller must handle a record more than once safely. Close it when done:
// the member leaves the group.
func NewKafkaGroupConsumer(
	ctx context.Context, brokers []string, clientID string, group KafkaGroup,
) (*kgo.Client, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ClientID(clientID),
		kgo.ConsumerGroup(group.Name),
		kgo.ConsumeTopics(group.Topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
	)
	if err != nil {
		return nil, fmt.Errorf("create kafka group consumer: %w", err)
	}
	if err := client.Ping(ctx); err != nil {
		client.Close()
		return nil, fmt.Errorf("ping kafka: %w", err)
	}
	return client, nil
}
