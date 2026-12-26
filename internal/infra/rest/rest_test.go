package rest

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/switchyard-hq/usage-ledger/internal/domain/budget"
	"github.com/switchyard-hq/usage-ledger/internal/domain/usage"
	"github.com/switchyard-hq/usage-ledger/internal/platform"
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

// fakeLedger answers with err, or fixed totals, recording what was asked.
type fakeLedger struct {
	err    error
	mu     sync.Mutex
	team   string
	month  time.Time
	period usage.Period
	group  usage.GroupBy
}

func (f *fakeLedger) MonthToDate(_ context.Context, team string, month time.Time) (budget.Micros, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.team, f.month = team, month
	return 1250, f.err
}

func (f *fakeLedger) Report(_ context.Context, period usage.Period, group usage.GroupBy) ([]usage.Total, error) {
	f.period, f.group = period, group
	return []usage.Total{{Group: "flash", PromptTokens: 12, CompletionTokens: 3, Cost: 40, Requests: 2}}, f.err
}

func (f *fakeLedger) KeysLastUsed(context.Context) ([]usage.KeyActivity, error) {
	return []usage.KeyActivity{{KeyID: keyID, TeamID: teamID, LastUsedAt: ledgerNow}}, f.err
}

// observed records what the handler tells its request observer.
type observed struct {
	mu       sync.Mutex
	started  int
	finished []string // "METHOD route status"
}

func (o *observed) RequestStarted(context.Context) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.started++
}

func (o *observed) RequestFinished(_ context.Context, route, method string, status int, _ time.Duration) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.finished = append(o.finished, method+" "+route+" "+http.StatusText(status))
}

// handlerOptions shape newLedgerHandler; the zero value is a healthy ledger.
type handlerOptions struct {
	ledger   *fakeLedger
	logs     *bytes.Buffer
	observer RequestObserver
	tracing  Tracing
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
	adminAuth, err := NewAdminAuth(platform.Secret(testAdminToken), 0, &fakeAuditor{}, time.Now, logger)
	require.NoError(t, err)
	serviceAuth, err := NewServiceAuth(platform.Secret(testServiceToken))
	require.NoError(t, err)
	return NewHandler(logger, Controllers{
		Health:       NewHealthController(platform.NewHealth(nil)),
		Docs:         NewDocsController(),
		SpendReports: NewSpendReportsController(options.ledger, adminAuth, func() time.Time { return ledgerNow }, logger),
		MonthSpend:   NewMonthSpendController(options.ledger, serviceAuth, logger),
		Requests:     options.observer,
		Tracing:      options.tracing,
	})
}

// call sends a request with authorization (none when empty).
func call(t *testing.T, handler http.Handler, authorization, method, path string) *httptest.ResponseRecorder {
	t.Helper()
	request := httptest.NewRequestWithContext(t.Context(), method, path, strings.NewReader(""))
	if authorization != "" {
		request.Header.Set("Authorization", authorization)
	}
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	return recorder
}

func adminCall(t *testing.T, handler http.Handler, path string) *httptest.ResponseRecorder {
	t.Helper()
	return call(t, handler, "Bearer "+testAdminToken, http.MethodGet, path)
}

func TestNewHandler_Routes(t *testing.T) {
	t.Parallel()
	handler := newLedgerHandler(t, handlerOptions{})
	tests := map[string]struct {
		method, path string
		want         int
	}{
		"health":       {http.MethodGet, "/health", http.StatusOK},
		"ready":        {http.MethodGet, "/ready", http.StatusOK},
		"spec":         {http.MethodGet, "/openapi.yaml", http.StatusOK},
		"swagger ui":   {http.MethodGet, "/docs", http.StatusOK},
		"no chat here": {http.MethodPost, "/v1/chat/completions", http.StatusNotFound},
		"unknown path": {http.MethodGet, "/nope", http.StatusNotFound},
		"wrong method": {http.MethodPost, "/health", http.StatusMethodNotAllowed},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.want, call(t, handler, "", tc.method, tc.path).Code)
		})
	}
}

func TestNewHandler_LogsRequestsButNotHealthChecks(t *testing.T) {
	t.Parallel()
	var logs bytes.Buffer
	handler := newLedgerHandler(t, handlerOptions{logs: &logs})

	call(t, handler, "", http.MethodGet, "/health")
	call(t, handler, "", http.MethodGet, "/ready")
	assert.Empty(t, logs.String(), "probes are not logged")

	call(t, handler, "", http.MethodGet, "/nope")
	assert.Contains(t, logs.String(), "/nope")
	assert.Contains(t, logs.String(), "request_id")
}

func TestNewHandler_RequestID(t *testing.T) {
	t.Parallel()
	handler := newLedgerHandler(t, handlerOptions{})
	tests := map[string]struct {
		sent     string
		keepSent bool
	}{
		"kept when sane":     {sent: "abc-123_x.y", keepSent: true},
		"made when missing":  {sent: ""},
		"made when insane":   {sent: "bad id\twith spaces"},
		"made when too long": {sent: strings.Repeat("a", 129)},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			recorder := httptest.NewRecorder()
			request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/health", http.NoBody)
			request.Header.Set("X-Request-ID", tc.sent)
			handler.ServeHTTP(recorder, request)
			got := recorder.Header().Get("X-Request-ID")
			assert.NotEmpty(t, got)
			assert.Equal(t, tc.keepSent, got == tc.sent)
		})
	}
}

func TestObserve_ReportsEachRequestByRoutePattern(t *testing.T) {
	t.Parallel()
	observer := &observed{}
	handler := newLedgerHandler(t, handlerOptions{observer: observer})
	call(t, handler, "", http.MethodGet, "/health")
	call(t, handler, "", http.MethodGet, "/teams/123")

	assert.Equal(t, 2, observer.started)
	assert.Equal(t, []string{"GET /health OK", "GET unmatched Not Found"}, observer.finished,
		"labelled by pattern, never by raw path, so IDs cannot explode the series")
}

func TestObserve_TracesEachRequest(t *testing.T) {
	t.Parallel()
	recorder := tracetest.NewSpanRecorder()
	handler := newLedgerHandler(t, handlerOptions{
		ledger: &fakeLedger{err: errLedgerDown},
		tracing: Tracing{
			Tracer:     sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder)).Tracer("test"),
			Propagator: propagation.TraceContext{},
		},
	})
	const callerTrace = "4bf92f3577b34da6a3ce929d0e0e4736"
	probe := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/health", nil)
	probe.Header.Set("Traceparent", "00-"+callerTrace+"-00f067aa0ba902b7-01")
	handler.ServeHTTP(httptest.NewRecorder(), probe)
	call(t, handler, "", http.MethodGet, "/teams/123")
	adminCall(t, handler, "/admin/v1/keys/last-used")

	spans := recorder.Ended()
	require.Len(t, spans, 3)
	health, unknown, failed := spans[0], spans[1], spans[2]
	assert.Equal(t, "GET /health", health.Name())
	assert.Equal(t, trace.SpanKindServer, health.SpanKind())
	assert.Equal(t, callerTrace, health.SpanContext().TraceID().String(), "joins the caller's trace")
	assert.Contains(t, health.Attributes(), attribute.String("http.route", "/health"))
	assert.Contains(t, health.Attributes(), attribute.Int("http.response.status_code", http.StatusOK))
	assert.Equal(t, "GET", unknown.Name(), "no route, so no path in the name")
	assert.Equal(t, codes.Unset, unknown.Status().Code, "a 404 is the caller's mistake")
	assert.Equal(t, "GET /admin/v1/keys/last-used", failed.Name())
	assert.Equal(t, codes.Error, failed.Status().Code, "a 5xx is the ledger's")
}

func TestDocsController_ServesTheSpecAndSwaggerUI(t *testing.T) {
	t.Parallel()
	handler := newLedgerHandler(t, handlerOptions{})

	spec := call(t, handler, "", http.MethodGet, "/openapi.yaml")
	assert.Equal(t, "application/yaml", spec.Header().Get("Content-Type"))
	assert.Contains(t, spec.Body.String(), `swagger: "2.0"`)
	assert.Contains(t, spec.Body.String(), "/internal/v1/teams/{team_id}/month-spend")

	page := call(t, handler, "", http.MethodGet, "/docs")
	assert.Contains(t, page.Header().Get("Content-Type"), "text/html")
	assert.Contains(t, page.Body.String(), `url: "/openapi.yaml"`)
}
