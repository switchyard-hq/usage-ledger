package rest

import (
	"context"
	"log/slog"
	"net/http"
	"time"

	"github.com/google/uuid"

	"github.com/switchyard-hq/usage-ledger/internal/domain/budget"
)

// monthSpender reads what a team spent in a month; postgres.Ledger is one.
type monthSpender interface {
	MonthToDate(ctx context.Context, teamID string, month time.Time) (budget.Micros, error)
}

// MonthSpendController answers the internal month-spend API, which the
// gateway calls to seed a team's spend counter
// (resources/contracts/http/usage-ledger-internal.v1.yaml).
type MonthSpendController struct {
	ledger monthSpender
	auth   *ServiceAuth
	log    *slog.Logger
}

// NewMonthSpendController returns the month-spend controller.
func NewMonthSpendController(ledger monthSpender, auth *ServiceAuth, log *slog.Logger) *MonthSpendController {
	return &MonthSpendController{ledger: ledger, auth: auth, log: log}
}

// teamMonthSpend answers GET /internal/v1/teams/{team_id}/month-spend.
//
//	@Summary		What a team spent in a month (internal)
//	@Description	For other Switchyard services only: the edge never routes /internal/.
//	@Description	A team with no recorded calls spent 0.
//	@Tags			internal
//	@Produce		json
//	@Security		ServiceToken
//	@Param			team_id	path		string	true	"team ID"
//	@Param			month	query		string	true	"YYYY-MM"
//	@Success		200		{object}	teamMonthSpendResponse
//	@Failure		400		{object}	errorBody	"malformed team ID or month"
//	@Failure		401		{object}	errorBody	"missing or wrong service token"
//	@Router			/internal/v1/teams/{team_id}/month-spend [get]
func (c *MonthSpendController) teamMonthSpend(w http.ResponseWriter, r *http.Request) {
	teamID := r.PathValue("team_id")
	if _, err := uuid.Parse(teamID); err != nil {
		writeError(w, http.StatusBadRequest, codeInvalidRequest, "team_id must be a team ID")
		return
	}
	month, err := time.Parse(monthFormat, r.URL.Query().Get("month"))
	if err != nil {
		writeError(w, http.StatusBadRequest, codeInvalidRequest, "month must be YYYY-MM")
		return
	}
	spent, err := c.ledger.MonthToDate(r.Context(), teamID, month)
	if err != nil {
		c.log.ErrorContext(r.Context(), "month spend request failed", slog.Any("error", err))
		writeError(w, http.StatusInternalServerError, codeInternal, "internal error")
		return
	}
	writeJSON(w, http.StatusOK, teamMonthSpendResponse{
		TeamID: teamID, Month: month.Format(monthFormat), SpentMicros: int64(spent),
	})
}
