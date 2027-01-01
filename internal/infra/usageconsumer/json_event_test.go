package usageconsumer

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/santhosh-tekuri/jsonschema/v6"
	"github.com/stretchr/testify/require"

	"github.com/switchyard-hq/usage-ledger/internal/domain/usage"
)

// usageEventContract is this repo's copy of the usage event schema; CI
// checks it matches the canonical copy in switchyard-hq/switchyard-platform.
const usageEventContract = "../../../resources/contracts/events/usage-event.v1.json"

// testEvent is a usage event as llm-gateway would publish it.
func testEvent() usage.Event {
	return usage.Event{
		ID:        "0193f2a1-7c3e-7000-8000-0000000000e1",
		RequestID: "req-1", TeamID: "0193f2a1-7c3e-7000-8000-000000000001", KeyID: "0193f2a1-7c3e-7000-8000-000000000002",
		Provider: "gemini-primary", Model: "gemini-3.6-flash", PromptTokens: 12, CompletionTokens: 7, ReasoningTokens: 2,
		Cost: 4, Status: 200, Latency: 1500 * time.Millisecond, FallbackCount: 1, Streamed: true,
		OccurredAt: time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC),
	}
}

// encode is what llm-gateway's publisher puts on the topic for event.
func encode(event usage.Event) ([]byte, error) {
	if err := event.Validate(); err != nil {
		return nil, fmt.Errorf("invalid usage event: %w", err)
	}
	return json.Marshal(jsonEvent{
		SchemaVersion: usage.SchemaVersion, EventID: event.ID,
		RequestID: event.RequestID, TeamID: event.TeamID, KeyID: event.KeyID,
		Provider: event.Provider, Model: event.Model,
		PromptTokens: event.PromptTokens, CompletionTokens: event.CompletionTokens,
		ReasoningTokens: event.ReasoningTokens, CostMicros: int64(event.Cost), UsageEstimated: event.UsageEstimated,
		Status: event.Status, LatencyMS: event.Latency.Milliseconds(), FallbackCount: event.FallbackCount,
		Streamed: event.Streamed, OccurredAt: event.OccurredAt.UTC(),
	})
}

// TestWireEvent_MatchesTheUsageEventContract: the event the consumer reads
// is the one the contract describes, field for field.
func TestWireEvent_MatchesTheUsageEventContract(t *testing.T) {
	t.Parallel()
	content, err := os.ReadFile(usageEventContract)
	require.NoError(t, err)
	document, err := jsonschema.UnmarshalJSON(bytes.NewReader(content))
	require.NoError(t, err)
	compiler := jsonschema.NewCompiler()
	require.NoError(t, compiler.AddResource("usage-event.v1.json", document))
	schema, err := compiler.Compile("usage-event.v1.json")
	require.NoError(t, err)

	value, err := encode(testEvent())
	require.NoError(t, err)
	instance, err := jsonschema.UnmarshalJSON(bytes.NewReader(value))
	require.NoError(t, err)
	require.NoError(t, schema.Validate(instance))
}
