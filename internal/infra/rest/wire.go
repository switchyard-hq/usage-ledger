package rest

import "time"

// monthSpendResponse is what a team spent in a month (the admin API).
type monthSpendResponse struct {
	TeamID     string `example:"0193f1c2-7b1e-7cc0-9a3e-1f2d3c4b5a69" json:"team_id"`
	Month      string `example:"2026-12"                              json:"month"`
	CostMicros int64  `example:"1250000"                              json:"cost_micros"` // micro-dollars
} //	@name	MonthSpend

// teamMonthSpendResponse is what a team spent in a month (the internal
// API, as resources/contracts/http/usage-ledger-internal.v1.yaml has it).
type teamMonthSpendResponse struct {
	TeamID      string `example:"0193f1c2-7b1e-7cc0-9a3e-1f2d3c4b5a69" json:"team_id"`
	Month       string `example:"2026-12"                              json:"month"`
	SpentMicros int64  `example:"1250000"                              json:"spent_micros"` // micro-dollars
} //	@name	TeamMonthSpend

// spendReportResponse totals spend over a period, by team, model or day.
type spendReportResponse struct {
	From    string       `example:"2026-12-01" json:"from"`
	To      string       `example:"2026-12-31" json:"to"`
	GroupBy string       `example:"team"       json:"group_by"`
	Data    []spendTotal `json:"data"` // ordered by group
} //	@name	SpendReport

// spendTotal is what one group spent over the period.
type spendTotal struct {
	// The team ID, the model (empty for calls every attempt failed) or the day (YYYY-MM-DD).
	Group            string `example:"0193f1c2-7b1e-7cc0-9a3e-1f2d3c4b5a69" json:"group"`
	PromptTokens     int64  `example:"12000"                                json:"prompt_tokens"`
	CompletionTokens int64  `example:"3400"                                 json:"completion_tokens"`
	CostMicros       int64  `example:"1250000"                              json:"cost_micros"` // micro-dollars
	Requests         int64  `example:"42"                                   json:"requests"`
} //	@name	SpendTotal

// keyActivityList is every key that has made a call, most recent first.
type keyActivityList struct {
	Data []keyActivity `json:"data"`
} //	@name	KeyActivityList

// keyActivity is when a key last made a call.
type keyActivity struct {
	KeyID      string    `example:"0193f1c2-8c2f-7dd1-8b4f-2e3d4c5b6a70" json:"key_id"`
	TeamID     string    `example:"0193f1c2-7b1e-7cc0-9a3e-1f2d3c4b5a69" json:"team_id"`
	LastUsedAt time.Time `json:"last_used_at"`
} //	@name	KeyActivity
