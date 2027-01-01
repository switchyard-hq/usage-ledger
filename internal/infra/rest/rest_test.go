package rest

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/switchyard-hq/go-service-kit/httpapi"
	"github.com/switchyard-hq/go-service-kit/httpserver"
	"github.com/switchyard-hq/go-service-kit/secret"

	"github.com/switchyard-hq/usage-ledger/internal/domain/budget"
	"github.com/switchyard-hq/usage-ledger/internal/domain/usage"
)

const (
	teamID            = "0193f1c2-7b1e-7cc0-9a3e-1f2d3c4b5a69"
	keyID             = "0193f1c2-8c2f-7dd1-8b4f-2e3d4c5b6a70"
	testServiceToken  = "test-service-token-0123456789abcdef"
	errLedgerDownText = "ledger down"
)

var (
	ledgerNow     = time.Date(2026, 12, 22, 9, 0, 0, 0, time.UTC) //nolint:gochecknoglobals // a fixed clock
	errLedgerDown = errors.New(errLedgerDownText)
)

// fakeLedger answers with err, or fixed totals.
type fakeLedger struct{ err error }

func (f *fakeLedger) MonthToDate(context.Context, string, time.Time) (budget.Micros, error) {
	return 1250, f.err
}

func (f *fakeLedger) Report(context.Context, usage.Period, usage.GroupBy) ([]usage.Total, error) {
	return []usage.Total{{Group: "flash", PromptTokens: 12, CompletionTokens: 3, Cost: 40, Requests: 2}}, f.err
}

func (f *fakeLedger) KeysLastUsed(context.Context) ([]usage.KeyActivity, error) {
	return []usage.KeyActivity{{KeyID: keyID, TeamID: teamID, LastUsedAt: ledgerNow}}, f.err
}

// handlerOptions shape newLedgerHandler; the zero value is a healthy ledger.
type handlerOptions struct {
	sessions fakeSessions
	ledger   *fakeLedger
	logs     *bytes.Buffer
}

// newLedgerHandler is the usage ledger's whole HTTP handler over a fake ledger.
func newLedgerHandler(t *testing.T, options handlerOptions) http.Handler {
	t.Helper()
	if options.ledger == nil {
		options.ledger = &fakeLedger{}
	}
	if options.logs == nil {
		options.logs = &bytes.Buffer{}
	}
	logger := slog.New(slog.NewJSONHandler(options.logs, nil))
	adminAuth, err := NewAdminAuth(secret.Value(testAdminToken), options.sessions, 0, &fakeAuditor{}, time.Now, logger)
	require.NoError(t, err)
	serviceAuth, err := httpapi.NewServiceAuth(secret.Value(testServiceToken))
	require.NoError(t, err)
	return NewHandler(logger, Controllers{
		Health:       NewHealthController(httpserver.NewHealth(nil)),
		Docs:         NewDocsController(),
		SpendReports: NewSpendReportsController(options.ledger, adminAuth, func() time.Time { return ledgerNow }, logger),
		MonthSpend:   NewMonthSpendController(options.ledger, serviceAuth, logger),
	})
}

// call gets path with authorization (none when empty).
func call(t *testing.T, handler http.Handler, authorization, path string) *httptest.ResponseRecorder {
	t.Helper()
	request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil)
	if authorization != "" {
		request.Header.Set("Authorization", authorization)
	}
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	return recorder
}

func adminCall(t *testing.T, handler http.Handler, path string) *httptest.ResponseRecorder {
	t.Helper()
	return call(t, handler, "Bearer "+testAdminToken, path)
}

func TestNewHandler_LogsRequestsButNotHealthChecks(t *testing.T) {
	t.Parallel()
	var logs bytes.Buffer
	handler := newLedgerHandler(t, handlerOptions{logs: &logs})

	call(t, handler, "", "/health")
	call(t, handler, "", "/ready")
	assert.Empty(t, logs.String(), "probes are not logged")

	call(t, handler, "", "/nope")
	assert.Contains(t, logs.String(), "/nope")
	assert.Contains(t, logs.String(), "request_id")
}

func TestNewHandler_RefusesInTheErrorShape(t *testing.T) {
	t.Parallel()
	handler := newLedgerHandler(t, handlerOptions{})
	tests := map[string]struct {
		method, path, code string
		status             int
	}{
		"unknown path": {http.MethodGet, "/nope", httpapi.CodeNotFound, http.StatusNotFound},
		"wrong method": {http.MethodDelete, "/health", httpapi.CodeMethodNotAllowed, http.StatusMethodNotAllowed},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, httptest.NewRequestWithContext(t.Context(), test.method, test.path, nil))
			assert.Equal(t, test.status, recorder.Code)
			assert.Contains(t, recorder.Body.String(), `"code":"`+test.code+`"`)
			assert.Equal(t, test.status == http.StatusMethodNotAllowed, recorder.Header().Get("Allow") != "")
		})
	}
}
