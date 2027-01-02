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

// Package rest is the usage ledger's HTTP layer: the admin spend reports and
// the internal month-spend API.
// Handlers translate between HTTP and the ledger; they hold no business
// rules.
package rest

import (
	"net/http"

	"github.com/hammadallauddin/go-service-kit/httpapi"
)

// Controllers are the handlers the routes call.
type Controllers struct {
	SpendReports *SpendReportsController
	MonthSpend   *MonthSpendController
}

// Routes is the routing table. Probes, metrics and the API docs are
// go-service-kit's standard routes.
func Routes(controllers Controllers) []httpapi.Route {
	reports, monthSpend := controllers.SpendReports, controllers.MonthSpend
	guard := reports.auth.guard
	return []httpapi.Route{
		{Method: http.MethodGet, Path: "/admin/v1/spend/month-to-date", Handler: guard(reports.monthToDate)},
		{Method: http.MethodGet, Path: "/admin/v1/reports/spend", Handler: guard(reports.spendReport)},
		{Method: http.MethodGet, Path: "/admin/v1/keys/last-used", Handler: guard(reports.keysLastUsed)},
		{
			Method: http.MethodGet, Path: "/internal/v1/teams/{team_id}/month-spend",
			Handler: monthSpend.auth.Guard(WriteError, monthSpend.teamMonthSpend),
		},
	}
}
