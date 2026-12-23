package rest

import (
	"bytes"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/switchyard-hq/usage-ledger/internal/domain/usage"
)

func TestSpendReports_MonthToDate(t *testing.T) {
	t.Parallel()
	ledger := &fakeLedger{}
	handler := newLedgerHandler(t, handlerOptions{ledger: ledger})

	recorder := adminCall(t, handler, "/admin/v1/spend/month-to-date?team="+teamID+"&month=2026-11")
	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	assert.JSONEq(t, `{"team_id":"`+teamID+`","month":"2026-11","cost_micros":1250}`, recorder.Body.String())
	assert.Equal(t, time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC), ledger.month)

	recorder = adminCall(t, handler, "/admin/v1/spend/month-to-date?team="+teamID)
	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	assert.Contains(t, recorder.Body.String(), `"month":"2026-12"`, "this month when left out")
}

func TestSpendReports_MonthToDateErrors(t *testing.T) {
	t.Parallel()
	tests := map[string]struct {
		query  string
		ledger *fakeLedger
		want   int
	}{
		"no team":   {query: "", want: http.StatusBadRequest},
		"bad team":  {query: "team=support", want: http.StatusBadRequest},
		"bad month": {query: "team=" + teamID + "&month=2026-13", want: http.StatusBadRequest},
		"ledger down": {
			query: "team=" + teamID, ledger: &fakeLedger{err: errLedgerDown}, want: http.StatusInternalServerError,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var logs bytes.Buffer
			handler := newLedgerHandler(t, handlerOptions{ledger: tc.ledger, logs: &logs})
			recorder := adminCall(t, handler, "/admin/v1/spend/month-to-date?"+tc.query)
			assert.Equal(t, tc.want, recorder.Code, recorder.Body.String())
			if tc.want == http.StatusInternalServerError {
				assert.NotContains(t, recorder.Body.String(), errLedgerDownText, "the cause is logged, not returned")
				assert.Contains(t, logs.String(), errLedgerDownText)
			}
		})
	}
}

func TestSpendReports_SpendReport(t *testing.T) {
	t.Parallel()
	ledger := &fakeLedger{}
	handler := newLedgerHandler(t, handlerOptions{ledger: ledger})

	recorder := adminCall(t, handler, "/admin/v1/reports/spend?from=2026-12-01&to=2026-12-31&group_by=model")
	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	assert.JSONEq(t, `{"from":"2026-12-01","to":"2026-12-31","group_by":"model","data":[
		{"group":"flash","prompt_tokens":12,"completion_tokens":3,"cost_micros":40,"requests":2}]}`,
		recorder.Body.String())
	assert.Equal(t, usage.ByModel, ledger.group)
	assert.Equal(t, time.Date(2026, 12, 31, 0, 0, 0, 0, time.UTC), ledger.period.To)
}

func TestSpendReports_BadGroupBy400(t *testing.T) {
	t.Parallel()
	handler := newLedgerHandler(t, handlerOptions{})
	for _, group := range []string{"", "key"} {
		recorder := adminCall(t, handler, "/admin/v1/reports/spend?from=2026-12-01&to=2026-12-31&group_by="+group)
		assert.Equal(t, http.StatusBadRequest, recorder.Code, group)
		assert.Contains(t, recorder.Body.String(), "group_by must be team, model or day")
	}
}

func TestSpendReports_DateRangeValidation(t *testing.T) {
	t.Parallel()
	handler := newLedgerHandler(t, handlerOptions{})
	tests := map[string]string{
		"no dates":       "group_by=team",
		"bad from":       "from=2026-12&to=2026-12-31&group_by=team",
		"to before from": "from=2026-12-31&to=2026-12-01&group_by=team",
		"over a year":    "from=2025-01-01&to=2026-12-31&group_by=team",
	}
	for name, query := range tests {
		recorder := adminCall(t, handler, "/admin/v1/reports/spend?"+query)
		assert.Equal(t, http.StatusBadRequest, recorder.Code, name)
		assert.Contains(t, recorder.Body.String(), `"code":"invalid_request"`, name)
	}
	failing := newLedgerHandler(t, handlerOptions{ledger: &fakeLedger{err: errLedgerDown}})
	recorder := adminCall(t, failing, "/admin/v1/reports/spend?from=2026-12-01&to=2026-12-01&group_by=day")
	assert.Equal(t, http.StatusInternalServerError, recorder.Code)
}

func TestSpendReports_KeysLastUsed(t *testing.T) {
	t.Parallel()
	handler := newLedgerHandler(t, handlerOptions{})
	recorder := adminCall(t, handler, "/admin/v1/keys/last-used")
	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	assert.JSONEq(t, `{"data":[{"key_id":"`+keyID+`","team_id":"`+teamID+`","last_used_at":"2026-12-22T09:00:00Z"}]}`,
		recorder.Body.String())

	failing := newLedgerHandler(t, handlerOptions{ledger: &fakeLedger{err: errLedgerDown}})
	assert.Equal(t, http.StatusInternalServerError, adminCall(t, failing, "/admin/v1/keys/last-used").Code)
}

func TestSpendReports_NeedTheAdminToken(t *testing.T) {
	t.Parallel()
	for _, path := range []string{
		"/admin/v1/spend/month-to-date?team=" + teamID,
		"/admin/v1/reports/spend?from=2026-12-01&to=2026-12-31&group_by=team",
		"/admin/v1/keys/last-used",
	} {
		handler := newLedgerHandler(t, handlerOptions{}) // fresh, so earlier failures do not lock the caller out
		assert.Equal(t, http.StatusUnauthorized, call(t, handler, "", http.MethodGet, path).Code, path)
		assert.Equal(t, http.StatusUnauthorized,
			call(t, handler, "Bearer "+testServiceToken, http.MethodGet, path).Code, "the service token is not the admin token")
	}
}
