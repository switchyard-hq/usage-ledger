//	@title			Switchyard usage ledger API
//	@version		1.0
//	@description	Spend reports from the ledger of every gateway call, and the internal month-spend API.
//	@license.name	Apache-2.0
//	@BasePath		/

//	@securityDefinitions.apikey	AdminToken
//	@in							header
//	@name						Authorization
//	@description				"Bearer " and the admin token. The console sends its session cookie instead.

//	@securityDefinitions.apikey	ServiceToken
//	@in							header
//	@name						Authorization
//	@description				"Bearer " followed by the service token other Switchyard services share.

// Package rest is the usage ledger's HTTP layer: the admin spend reports,
// the internal month-spend API, health checks, metrics and the API docs.
// Handlers translate between HTTP and the ledger; they hold no business
// rules.
package rest

import (
	"crypto/rand"
	"log/slog"
	"net/http"
	"regexp"

	"github.com/switchyard-hq/usage-ledger/internal/platform"
)

// headerRequestID carries the request's ID, kept from the caller when sane.
const headerRequestID = "X-Request-ID"

// Controllers are the handlers the routes call.
type Controllers struct {
	Health       *HealthController
	Docs         *DocsController
	Metrics      *MetricsController
	SpendReports *SpendReportsController
	MonthSpend   *MonthSpendController
	// Requests is told about every request; nil observes nothing.
	Requests RequestObserver
	// Tracing traces every request; the zero value traces nothing.
	Tracing Tracing
}

// route is one entry of the routing table.
type route struct {
	Method  string
	Path    string
	Handler http.HandlerFunc
	// Quiet routes (probes, scrapes) stay out of the access log.
	Quiet bool
}

// NewHandler serves the routes, giving every request an ID, an access-log
// line (except quiet routes), a trace span and metrics.
func NewHandler(logger *slog.Logger, controllers Controllers) http.Handler {
	mux := http.NewServeMux()
	var quiet []string
	for _, entry := range routes(controllers) {
		mux.HandleFunc(entry.Method+" "+entry.Path, entry.Handler)
		if entry.Quiet {
			quiet = append(quiet, entry.Path)
		}
	}
	return observe(controllers.Requests, controllers.Tracing, withRequestID(platform.AccessLog(logger, quiet...)(mux)))
}

// routes is the routing table; a nil controller leaves its routes out.
func routes(c Controllers) []route { //nolint:varnamelen // c is read once per line of the table
	table := []route{
		{Method: http.MethodGet, Path: "/health", Handler: c.Health.live, Quiet: true},
		{Method: http.MethodGet, Path: "/ready", Handler: c.Health.ready, Quiet: true},
		{Method: http.MethodGet, Path: "/openapi.yaml", Handler: c.Docs.spec},
		{Method: http.MethodGet, Path: "/docs", Handler: c.Docs.swaggerUI},
	}
	if c.Metrics != nil {
		table = append(table, route{Method: http.MethodGet, Path: "/metrics", Handler: c.Metrics.scrape, Quiet: true})
	}
	if c.SpendReports != nil {
		guard := c.SpendReports.auth.guard
		table = append(table,
			route{Method: http.MethodGet, Path: "/admin/v1/spend/month-to-date", Handler: guard(c.SpendReports.monthToDate)},
			route{Method: http.MethodGet, Path: "/admin/v1/reports/spend", Handler: guard(c.SpendReports.spendReport)},
			route{Method: http.MethodGet, Path: "/admin/v1/keys/last-used", Handler: guard(c.SpendReports.keysLastUsed)},
		)
	}
	if c.MonthSpend != nil {
		table = append(table, route{
			Method: http.MethodGet, Path: "/internal/v1/teams/{team_id}/month-spend",
			Handler: c.MonthSpend.auth.guard(c.MonthSpend.teamMonthSpend),
		})
	}
	return table
}

// withRequestID keeps a sane X-Request-ID from the caller, or makes one,
// and echoes it on the response.
func withRequestID(next http.Handler) http.Handler {
	saneID := regexp.MustCompile(`^[A-Za-z0-9._-]{1,128}$`)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := r.Header.Get(headerRequestID)
		if !saneID.MatchString(id) {
			id = rand.Text()
			r.Header.Set(headerRequestID, id)
		}
		w.Header().Set(headerRequestID, id)
		next.ServeHTTP(w, r)
	})
}
