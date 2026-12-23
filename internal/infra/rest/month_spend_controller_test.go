package rest

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/switchyard-hq/usage-ledger/internal/platform"
)

const monthSpendPath = "/internal/v1/teams/" + teamID + "/month-spend"

func serviceCall(t *testing.T, handler http.Handler, path string) *httptest.ResponseRecorder {
	t.Helper()
	return call(t, handler, "Bearer "+testServiceToken, http.MethodGet, path)
}

func TestMonthSpend_ReturnsTheTeamsSpendForTheMonth(t *testing.T) {
	t.Parallel()
	ledger := &fakeLedger{}
	handler := newLedgerHandler(t, handlerOptions{ledger: ledger})

	recorder := serviceCall(t, handler, monthSpendPath+"?month=2026-11")
	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	assert.JSONEq(t, `{"team_id":"`+teamID+`","month":"2026-11","spent_micros":1250}`, recorder.Body.String())
	assert.Equal(t, teamID, ledger.team)
	assert.Equal(t, time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC), ledger.month)
}

func TestMonthSpend_RejectsMalformedInput(t *testing.T) {
	t.Parallel()
	handler := newLedgerHandler(t, handlerOptions{})
	tests := map[string]string{
		"bad team":           "/internal/v1/teams/support/month-spend?month=2026-11",
		"no month":           monthSpendPath,
		"bad month":          monthSpendPath + "?month=2026-13",
		"a day, not a month": monthSpendPath + "?month=2026-11-01",
	}
	for name, path := range tests {
		recorder := serviceCall(t, handler, path)
		assert.Equal(t, http.StatusBadRequest, recorder.Code, name)
		assert.Contains(t, recorder.Body.String(), `"code":"invalid_request"`, name)
	}
}

func TestMonthSpend_LedgerDownIs500WithoutTheCause(t *testing.T) {
	t.Parallel()
	var logs bytes.Buffer
	handler := newLedgerHandler(t, handlerOptions{ledger: &fakeLedger{err: errLedgerDown}, logs: &logs})
	recorder := serviceCall(t, handler, monthSpendPath+"?month=2026-11")
	assert.Equal(t, http.StatusInternalServerError, recorder.Code)
	assert.NotContains(t, recorder.Body.String(), errLedgerDownText)
	assert.Contains(t, logs.String(), errLedgerDownText)
}

// TestMonthSpend_RefusesAMissingOrWrongServiceToken: only services holding
// the service token may call; the admin token does not open it, and no
// token is ever written to the log.
func TestMonthSpend_RefusesAMissingOrWrongServiceToken(t *testing.T) {
	t.Parallel()
	var logs bytes.Buffer
	handler := newLedgerHandler(t, handlerOptions{logs: &logs})
	for name, authorization := range map[string]string{
		"none":            "",
		"wrong":           "Bearer wrong-service-token-0123456789abcdef",
		"not bearer":      testServiceToken,
		"the admin token": "Bearer " + testAdminToken,
	} {
		recorder := call(t, handler, authorization, http.MethodGet, monthSpendPath+"?month=2026-11")
		assert.Equal(t, http.StatusUnauthorized, recorder.Code, name)
		var body errorBody
		require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &body), name)
		assert.Equal(t, codeInvalidServiceToken, body.Error.Code, name)
	}
	assert.NotContains(t, logs.String(), "wrong-service-token")
	assert.NotContains(t, logs.String(), testServiceToken)
}

func TestNewServiceAuth_WeakTokenRejected(t *testing.T) {
	t.Parallel()
	_, err := NewServiceAuth(platform.Secret("short"))
	require.ErrorIs(t, err, ErrWeakServiceToken)
}
