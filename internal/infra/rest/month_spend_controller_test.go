package rest

import (
	"bytes"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
)

// Request handling and the service token are covered end to end
// (cmd/usage-ledger/month_spend_test.go); this covers a failing ledger.
func TestMonthSpendController_LedgerDownIs500WithoutTheCause(t *testing.T) {
	t.Parallel()
	var logs bytes.Buffer
	handler := newLedgerHandler(t, handlerOptions{ledger: &fakeLedger{err: errLedgerDown}, logs: &logs})
	recorder := call(t, handler, "Bearer "+testServiceToken,
		"/internal/v1/teams/"+teamID+"/month-spend?month=2026-11")
	assert.Equal(t, http.StatusInternalServerError, recorder.Code)
	assert.NotContains(t, recorder.Body.String(), errLedgerDownText)
	assert.Contains(t, logs.String(), errLedgerDownText)
}
