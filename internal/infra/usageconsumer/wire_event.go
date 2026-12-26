package usageconsumer

import "time"

// wireEvent is a usage event as it travels on Topic: the JSON the gateway
// publishes, described by resources/contracts/events/usage-event.v1.json.
type wireEvent struct {
	SchemaVersion    int       `json:"schema_version"`
	EventID          string    `json:"event_id"`
	RequestID        string    `json:"request_id"`
	TeamID           string    `json:"team_id"`
	KeyID            string    `json:"key_id"`
	Provider         string    `json:"provider,omitempty"`
	Model            string    `json:"model,omitempty"`
	PromptTokens     int       `json:"prompt_tokens"`
	CompletionTokens int       `json:"completion_tokens"`
	ReasoningTokens  int       `json:"reasoning_tokens"`
	CostMicros       int64     `json:"cost_micros"`
	UsageEstimated   bool      `json:"usage_estimated"`
	Status           int       `json:"status"`
	LatencyMS        int64     `json:"latency_ms"`
	FallbackCount    int       `json:"fallback_count"`
	Streamed         bool      `json:"streamed"`
	OccurredAt       time.Time `json:"occurred_at"`
}
