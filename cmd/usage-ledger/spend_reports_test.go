//go:build e2e

package main_test

import (
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// ledgerRows is what the ledger holds for one team.
type ledgerRows struct {
	events   int   // usage_events rows
	cost     int64 // their cost
	requests int64 // daily_spend_totals requests
	totals   int64 // daily_spend_totals cost
}

// ledgerOf reads the ledger's rows for teamID. It runs inside
// require.Eventually, so it reports a failed query as no rows (assertions
// inside the condition's goroutine would only stop that goroutine).
func ledgerOf(t *testing.T, pool *pgxpool.Pool, teamID string) ledgerRows {
	t.Helper()
	var rows ledgerRows
	err := pool.QueryRow(t.Context(),
		"SELECT count(*), coalesce(sum(cost_micros), 0) FROM usage_events WHERE team_id = $1", teamID).
		Scan(&rows.events, &rows.cost)
	if err == nil {
		err = pool.QueryRow(t.Context(),
			"SELECT coalesce(sum(requests), 0), coalesce(sum(cost_micros), 0) FROM daily_spend_totals WHERE team_id = $1",
			teamID).Scan(&rows.requests, &rows.totals)
	}
	if err != nil {
		t.Logf("read the ledger: %v", err)
		return ledgerRows{}
	}
	return rows
}

// TestSpendReports_FinanceSeesEveryCallOnce: every usage event the gateway
// publishes is read into the ledger once, even when Kafka delivers it
// twice: one row per event, added once to the team's daily totals, and the
// key's last use recorded. The admin API's spend reports show the same
// totals. An event that breaks the contract is skipped, not retried.
// (Which replica counts a duplicate depends on the group's partition
// assignment, so the counters are checked in internal/infra/metrics.)
func TestSpendReports_FinanceSeesEveryCallOnce(t *testing.T) {
	t.Parallel()
	teamID, keyID := uuid.NewString(), uuid.NewString()
	first, second := newUsageEvent(teamID, keyID, 1500), newUsageEvent(teamID, keyID, 2500)
	second.Streamed = true
	publishRaw(t, `{"schema_version":1,"event_id":"not-a-uuid"}`)
	publish(t, first, second, first) // the first one redelivered

	pool := openDatabase(t)
	want := ledgerRows{events: 2, cost: 4000, requests: 2, totals: 4000}
	require.Eventually(t, func() bool { return ledgerOf(t, pool, teamID) == want }, ledgerWait, tick,
		"the ledger holds both calls once")
	var stored string
	require.NoError(t, pool.QueryRow(t.Context(),
		"SELECT request_id FROM usage_events WHERE event_id = $1", second.EventID).Scan(&stored))
	assert.Equal(t, second.RequestID, stored)
	var keyTeam string
	require.NoError(t, pool.QueryRow(t.Context(), "SELECT team_id FROM key_activities WHERE key_id = $1", keyID).
		Scan(&keyTeam))
	assert.Equal(t, teamID, keyTeam)

	spend := adminGet(t, "/admin/v1/spend/month-to-date?team="+teamID) // no month: this month
	require.Equal(t, http.StatusOK, spend.code, spend.body)
	assert.InDelta(t, 4000, spend.decoded(t)["cost_micros"], 0)
	assert.Equal(t, time.Now().UTC().Format("2006-01"), spend.decoded(t)["month"])

	today := time.Now().UTC().Format(time.DateOnly)
	report := adminGet(t, "/admin/v1/reports/spend?group_by=team&from="+today+"&to="+today)
	require.Equal(t, http.StatusOK, report.code, report.body)
	assert.Contains(t, report.decoded(t)["data"], map[string]any{
		"group": teamID, "requests": 2.0, "cost_micros": 4000.0, "prompt_tokens": 24.0, "completion_tokens": 10.0,
	})

	keys := adminGet(t, "/admin/v1/keys/last-used")
	require.Equal(t, http.StatusOK, keys.code, keys.body)
	assert.Contains(t, keys.body, `"key_id":"`+keyID+`"`, "the team's key is listed")
}

// TestSpendReports_UnknownTeamSpentNothing: the ledger knows only the teams
// that have spent, so a team with no usage (or one it never heard of) has
// spent 0 rather than being "not found": team-manager owns which teams exist.
func TestSpendReports_UnknownTeamSpentNothing(t *testing.T) {
	t.Parallel()
	spend := adminGet(t, "/admin/v1/spend/month-to-date?team="+uuid.NewString())
	require.Equal(t, http.StatusOK, spend.code, spend.body)
	assert.InDelta(t, 0, spend.decoded(t)["cost_micros"], 0)
}

func TestSpendReports_RejectBadRequests(t *testing.T) {
	t.Parallel()
	for name, path := range map[string]string{
		"no team":        "/admin/v1/spend/month-to-date",
		"bad team":       "/admin/v1/spend/month-to-date?team=support",
		"bad month":      "/admin/v1/spend/month-to-date?team=" + uuid.NewString() + "&month=2026-13",
		"no group_by":    "/admin/v1/reports/spend?from=2026-12-01&to=2026-12-31",
		"bad group_by":   "/admin/v1/reports/spend?from=2026-12-01&to=2026-12-31&group_by=key",
		"no dates":       "/admin/v1/reports/spend?group_by=team",
		"bad from":       "/admin/v1/reports/spend?from=2026-12&to=2026-12-31&group_by=team",
		"to before from": "/admin/v1/reports/spend?from=2026-12-31&to=2026-12-01&group_by=team",
		"over a year":    "/admin/v1/reports/spend?from=2025-01-01&to=2026-12-31&group_by=team",
	} {
		answer := adminGet(t, path)
		assert.Equal(t, http.StatusBadRequest, answer.code, name)
		assert.Contains(t, answer.body, `"code":"invalid_request"`, name)
	}
}

// TestSpendReports_NeedASessionOrTheAdminToken: the finance reports open to
// people signed in to the console and to the admin token; the service token
// other services hold does not open them.
func TestSpendReports_NeedASessionOrTheAdminToken(t *testing.T) {
	t.Parallel()
	path := serviceURL + "/admin/v1/keys/last-used"
	assert.Equal(t, http.StatusUnauthorized, get(t, "", path).code)
	assert.Equal(t, http.StatusUnauthorized, get(t, testServiceToken, path).code)
	for session, want := range map[string]int{
		testSession: http.StatusOK, "SESSIONTHATENDED": http.StatusUnauthorized,
	} {
		request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, path, nil)
		require.NoError(t, err)
		request.Header.Set("Cookie", "switchyard_session="+session)
		response, err := testClient.Do(request)
		require.NoError(t, err)
		require.NoError(t, response.Body.Close())
		assert.Equal(t, want, response.StatusCode, session)
	}
}
