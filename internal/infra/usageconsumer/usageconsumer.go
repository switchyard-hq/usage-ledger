// Package usageconsumer stores the usage events llm-gateway publishes to
// Kafka in the ledger.
package usageconsumer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/hammadallauddin/go-service-kit/kafka"

	"github.com/switchyard-hq/usage-ledger/internal/domain/budget"
	"github.com/switchyard-hq/usage-ledger/internal/domain/usage"
)

// Topic carries one usage event per gateway call, published by llm-gateway.
const Topic = "switchyard.usage.v1"

// Group is the consumer group the ledger reads Topic in: the replicas share
// its partitions, and its committed offsets survive restarts.
const Group = "switchyard-ledger"

// errUnknownSchema: a message of a schema version this consumer cannot read.
var errUnknownSchema = errors.New("unknown schema_version")

// recorder stores events; postgres.Ledger is one. inserted is false for an
// event already stored.
type recorder interface {
	Record(ctx context.Context, event usage.Event) (inserted bool, err error)
}

// Consumer stores usage events. A message may come twice; the store ignores
// events it already has.
type Consumer struct {
	store recorder
}

// New returns a consumer that stores events in store.
func New(store recorder) *Consumer { return &Consumer{store: store} }

// Handle stores message's event. A message that is no valid event is discarded;
// while the store fails, the same one is tried again.
func (c *Consumer) Handle(ctx context.Context, message kafka.Message) error {
	event, err := decode(message.Value)
	if err != nil {
		return kafka.Invalid(err) //nolint:wrapcheck // marks the error, which decode made
	}
	if _, err := c.store.Record(ctx, event); err != nil {
		return fmt.Errorf("store usage event %s: %w", event.ID, err)
	}
	return nil
}

// decode reads a message's value as a valid usage event.
func decode(value []byte) (usage.Event, error) {
	var body jsonEvent
	if err := json.Unmarshal(value, &body); err != nil {
		return usage.Event{}, fmt.Errorf("decode usage event: %w", err)
	}
	if body.SchemaVersion != usage.SchemaVersion {
		return usage.Event{}, fmt.Errorf("%w %d", errUnknownSchema, body.SchemaVersion)
	}
	event := usage.Event{
		ID: body.EventID, RequestID: body.RequestID, TeamID: body.TeamID, KeyID: body.KeyID,
		Provider: body.Provider, Model: body.Model,
		PromptTokens: body.PromptTokens, CompletionTokens: body.CompletionTokens,
		ReasoningTokens: body.ReasoningTokens, Cost: budget.Micros(body.CostMicros),
		UsageEstimated: body.UsageEstimated, Status: body.Status,
		Latency: time.Duration(body.LatencyMS) * time.Millisecond, FallbackCount: body.FallbackCount,
		Streamed: body.Streamed, OccurredAt: body.OccurredAt,
	}
	if err := event.Validate(); err != nil {
		return usage.Event{}, fmt.Errorf("invalid usage event: %w", err)
	}
	return event, nil
}
