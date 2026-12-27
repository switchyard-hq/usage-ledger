package rest

import (
	"bytes"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
)

// Request handling is covered end to end (cmd/usage-ledger/spend_reports_test.go);
// this covers what e2e cannot reach cheaply: a failing ledger.
func TestSpendReportsController_LedgerDownIs500WithoutTheCause(t *testing.T) {
	t.Parallel()
	for _, path := range []string{
		"/admin/v1/spend/month-to-date?team=" + teamID,
		"/admin/v1/reports/spend?from=2026-12-01&to=2026-12-01&group_by=day",
		"/admin/v1/keys/last-used",
	} {
		var logs bytes.Buffer
		handler := newLedgerHandler(t, handlerOptions{ledger: &fakeLedger{err: errLedgerDown}, logs: &logs})
		recorder := adminCall(t, handler, path)
		assert.Equal(t, http.StatusInternalServerError, recorder.Code, path)
		assert.NotContains(t, recorder.Body.String(), errLedgerDownText, path)
		assert.Contains(t, logs.String(), errLedgerDownText, path)
	}
}
