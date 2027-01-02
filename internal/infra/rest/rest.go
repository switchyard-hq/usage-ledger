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
	"log/slog"
	"net/http"

	"github.com/hammadallauddin/go-service-kit/httpapi"
)

// Controllers are the handlers the routes call.
type Controllers struct {
	Health       *HealthController
	Docs         *DocsController
	Metrics      *MetricsController
	SpendReports *SpendReportsController
	MonthSpend   *MonthSpendController
	// Requests is told about every request; nil observes nothing.
	Requests httpapi.RequestObserver
	// Tracing traces every request; the zero value traces nothing.
	Tracing httpapi.Tracing
}

// NewHandler serves the routes.
func NewHandler(logger *slog.Logger, controllers Controllers) http.Handler {
	return httpapi.NewHandler(routes(controllers), httpapi.HandlerOptions{
		Logger: logger, WriteError: writeError, Requests: controllers.Requests, Tracing: controllers.Tracing,
	})
}

// routes is the routing table; a nil controller leaves its routes out.
func routes(c Controllers) []httpapi.Route { //nolint:varnamelen // c is read once per line of the table
	table := []httpapi.Route{
		{Method: http.MethodGet, Path: "/health", Handler: c.Health.live, Quiet: true},
		{Method: http.MethodGet, Path: "/ready", Handler: c.Health.ready, Quiet: true},
		{Method: http.MethodGet, Path: "/openapi.yaml", Handler: c.Docs.spec},
		{Method: http.MethodGet, Path: "/docs", Handler: c.Docs.swaggerUI},
	}
	if c.Metrics != nil {
		table = append(table, httpapi.Route{Method: http.MethodGet, Path: "/metrics", Handler: c.Metrics.scrape, Quiet: true})
	}
	if c.SpendReports != nil {
		guard := c.SpendReports.auth.guard
		table = append(table,
			httpapi.Route{
				Method: http.MethodGet, Path: "/admin/v1/spend/month-to-date", Handler: guard(c.SpendReports.monthToDate),
			},
			httpapi.Route{Method: http.MethodGet, Path: "/admin/v1/reports/spend", Handler: guard(c.SpendReports.spendReport)},
			httpapi.Route{Method: http.MethodGet, Path: "/admin/v1/keys/last-used", Handler: guard(c.SpendReports.keysLastUsed)},
		)
	}
	if c.MonthSpend != nil {
		table = append(table, httpapi.Route{
			Method: http.MethodGet, Path: "/internal/v1/teams/{team_id}/month-spend",
			Handler: c.MonthSpend.auth.Guard(writeError, c.MonthSpend.teamMonthSpend),
		})
	}
	return table
}
