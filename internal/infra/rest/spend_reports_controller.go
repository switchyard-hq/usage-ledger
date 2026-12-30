package rest

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/google/uuid"

	"github.com/switchyard-hq/usage-ledger/internal/domain/budget"
	"github.com/switchyard-hq/usage-ledger/internal/domain/usage"
)

// Formats of the report endpoints' query parameters.
const (
	monthFormat = "2006-01"
	dayFormat   = time.DateOnly
)

// errBadQuery: a query parameter is missing or malformed.
var errBadQuery = errors.New("invalid query")

// ledgerReader reads the ledger's totals; postgres.Ledger is one.
type ledgerReader interface {
	MonthToDate(ctx context.Context, teamID string, month time.Time) (budget.Micros, error)
	Report(ctx context.Context, period usage.Period, group usage.GroupBy) ([]usage.Total, error)
	KeysLastUsed(ctx context.Context) ([]usage.KeyActivity, error)
}

// SpendReportsController answers the spend reports on the admin API, from
// the ledger. The ledger records calls a moment after they end, so the last
// few seconds' calls may not be counted yet. Every handler sits behind
// AdminAuth.
type SpendReportsController struct {
	ledger ledgerReader
	auth   *AdminAuth
	now    func() time.Time
	log    *slog.Logger
}

// NewSpendReportsController returns the reports controller; now picks the
// month when a request names none.
func NewSpendReportsController(
	ledger ledgerReader, auth *AdminAuth, now func() time.Time, log *slog.Logger,
) *SpendReportsController {
	return &SpendReportsController{ledger: ledger, auth: auth, now: now, log: log}
}

// monthToDate answers GET /admin/v1/spend/month-to-date.
//
//	@Summary		A team's spend this month
//	@Description	What the team spent in a calendar month (UTC), as the ledger has recorded it;
//	@Description	0 for a team with no recorded calls.
//	@Tags			reports
//	@Produce		json
//	@Security		AdminToken
//	@Param			team	query		string	true	"team ID"
//	@Param			month	query		string	false	"YYYY-MM; this month when left out"
//	@Success		200		{object}	monthSpendResponse
//	@Failure		400		{object}	errorBody	"missing or malformed team or month"
//	@Failure		401		{object}	errorBody	"not signed in, or wrong admin token"
//	@Failure		429		{object}	errorBody	"too many failed logins from this IP"
//	@Failure		503		{object}	errorBody	"who is signed in cannot be checked now"
//	@Router			/admin/v1/spend/month-to-date [get]
func (c *SpendReportsController) monthToDate(w http.ResponseWriter, r *http.Request) {
	teamID := r.URL.Query().Get("team")
	if _, err := uuid.Parse(teamID); err != nil {
		c.writeError(w, r, fmt.Errorf("%w: team must be a team ID", errBadQuery))
		return
	}
	month := c.now()
	if text := r.URL.Query().Get("month"); text != "" {
		var err error
		if month, err = time.Parse(monthFormat, text); err != nil {
			c.writeError(w, r, fmt.Errorf("%w: month must be YYYY-MM", errBadQuery))
			return
		}
	}
	spent, err := c.ledger.MonthToDate(r.Context(), teamID, month)
	if err != nil {
		c.writeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, monthSpendResponse{
		TeamID: teamID, Month: month.UTC().Format(monthFormat), CostMicros: int64(spent),
	})
}

// spendReport answers GET /admin/v1/reports/spend.
//
//	@Summary		Spend over a period
//	@Description	Totals per team, model or day over whole UTC days, both ends included, at most 366.
//	@Tags			reports
//	@Produce		json
//	@Security		AdminToken
//	@Param			from		query		string	true	"first day, YYYY-MM-DD"
//	@Param			to			query		string	true	"last day, YYYY-MM-DD"
//	@Param			group_by	query		string	true	"what to total by"	Enums(team, model, day)
//	@Success		200			{object}	spendReportResponse
//	@Failure		400			{object}	errorBody	"missing or malformed dates, a bad period or group_by"
//	@Failure		401			{object}	errorBody	"not signed in, or wrong admin token"
//	@Failure		429			{object}	errorBody	"too many failed logins from this IP"
//	@Failure		503			{object}	errorBody	"who is signed in cannot be checked now"
//	@Router			/admin/v1/reports/spend [get]
func (c *SpendReportsController) spendReport(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query()
	from, fromErr := time.Parse(dayFormat, query.Get("from"))
	to, toErr := time.Parse(dayFormat, query.Get("to"))
	if fromErr != nil || toErr != nil {
		c.writeError(w, r, fmt.Errorf("%w: from and to must be dates, YYYY-MM-DD", errBadQuery))
		return
	}
	period, err := usage.NewPeriod(from, to)
	if err != nil {
		c.writeError(w, r, err)
		return
	}
	group, err := usage.ParseGroupBy(query.Get("group_by"))
	if err != nil {
		c.writeError(w, r, err)
		return
	}
	totals, err := c.ledger.Report(r.Context(), period, group)
	if err != nil {
		c.writeError(w, r, err)
		return
	}
	report := spendReportResponse{
		From: period.From.Format(dayFormat), To: period.To.Format(dayFormat), GroupBy: string(group),
		Data: make([]spendTotal, len(totals)),
	}
	for i, total := range totals {
		report.Data[i] = spendTotal{
			Group: total.Group, PromptTokens: total.PromptTokens, CompletionTokens: total.CompletionTokens,
			CostMicros: int64(total.Cost), Requests: total.Requests,
		}
	}
	writeJSON(w, http.StatusOK, report)
}

// keysLastUsed answers GET /admin/v1/keys/last-used.
//
//	@Summary		When each key was last used
//	@Description	Every key that has made a call, most recently used first.
//	@Tags			reports
//	@Produce		json
//	@Security		AdminToken
//	@Success		200	{object}	keyActivityList
//	@Failure		401	{object}	errorBody	"not signed in, or wrong admin token"
//	@Failure		429	{object}	errorBody	"too many failed logins from this IP"
//	@Failure		503	{object}	errorBody	"who is signed in cannot be checked now"
//	@Router			/admin/v1/keys/last-used [get]
func (c *SpendReportsController) keysLastUsed(w http.ResponseWriter, r *http.Request) {
	activities, err := c.ledger.KeysLastUsed(r.Context())
	if err != nil {
		c.writeError(w, r, err)
		return
	}
	list := keyActivityList{Data: make([]keyActivity, len(activities))}
	for i, activity := range activities {
		list.Data[i] = keyActivity{KeyID: activity.KeyID, TeamID: activity.TeamID, LastUsedAt: activity.LastUsedAt}
	}
	writeJSON(w, http.StatusOK, list)
}

// writeError answers a bad query with 400 and anything else with 500,
// logging the cause instead of returning it.
func (c *SpendReportsController) writeError(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, errBadQuery), errors.Is(err, usage.ErrInvalidPeriod), errors.Is(err, usage.ErrInvalidGroupBy):
		writeError(w, http.StatusBadRequest, codeInvalidRequest, err.Error())
	default:
		c.log.ErrorContext(r.Context(), "report request failed", slog.Any("error", err))
		writeError(w, http.StatusInternalServerError, codeInternal, "internal error")
	}
}
