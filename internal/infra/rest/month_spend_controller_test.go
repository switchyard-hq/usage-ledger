package rest

import (
	"bytes"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/switchyard-hq/usage-ledger/internal/platform"
)

// Request handling and the service token are covered end to end
// (cmd/usage-ledger/month_spend_test.go); this covers a failing ledger.
func TestMonthSpendController_LedgerDownIs500WithoutTheCause(t *testing.T) {
	t.Parallel()
	var logs bytes.Buffer
	handler := newLedgerHandler(t, handlerOptions{ledger: &fakeLedger{err: errLedgerDown}, logs: &logs})
	recorder := call(t, handler, "Bearer "+testServiceToken, http.MethodGet,
		"/internal/v1/teams/"+teamID+"/month-spend?month=2026-11")
	assert.Equal(t, http.StatusInternalServerError, recorder.Code)
	assert.NotContains(t, recorder.Body.String(), errLedgerDownText)
	assert.Contains(t, logs.String(), errLedgerDownText)
}

func TestNewServiceAuth_WeakTokenRejected(t *testing.T) {
	t.Parallel()
	_, err := NewServiceAuth(platform.Secret("short"))
	require.ErrorIs(t, err, ErrWeakServiceToken)
}
