//go:build e2e

package main_test

import (
	"bytes"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/santhosh-tekuri/jsonschema/v6"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v3"
)

// monthSpendURL is the internal month-spend API for teamID and month on the
// service TestMain started.
func monthSpendURL(teamID, month string) string {
	return serviceURL + "/internal/v1/teams/" + teamID + "/month-spend?month=" + month
}

// TestMonthSpend_ReturnsWhatTheTeamSpentThatMonth: the gateway seeds a
// team's budget from this API, so it must return the ledger's total for
// the team and month, and nothing from other months or other teams.
func TestMonthSpend_ReturnsWhatTheTeamSpentThatMonth(t *testing.T) {
	t.Parallel()
	teamID, keyID := uuid.NewString(), uuid.NewString()
	thisMonth := newUsageEvent(teamID, keyID, 3000)
	lastMonth := newUsageEvent(teamID, keyID, 7000)
	// The last day of last month: a month before 31 December is "31 November",
	// which Go takes for 1 December.
	lastMonth.OccurredAt = lastMonth.OccurredAt.AddDate(0, 0, -lastMonth.OccurredAt.Day())
	otherTeam := newUsageEvent(uuid.NewString(), keyID, 9000)
	publish(t, thisMonth, lastMonth, otherTeam)

	month := thisMonth.OccurredAt.Format("2006-01")
	require.Eventually(t, func() bool {
		answer := get(t, testServiceToken, monthSpendURL(teamID, month))
		return answer.code == http.StatusOK && answer.decoded(t)["spent_micros"] == 3000.0
	}, ledgerWait, tick, "this month's spend reaches the API")
	answer := get(t, testServiceToken, monthSpendURL(teamID, month))
	assert.JSONEq(t, `{"team_id":"`+teamID+`","month":"`+month+`","spent_micros":3000}`, answer.body)

	// Its event may be stored after this month's, so it is waited for too.
	previousMonth := lastMonth.OccurredAt.Format("2006-01")
	require.Eventually(t, func() bool {
		answer := get(t, testServiceToken, monthSpendURL(teamID, previousMonth))
		return answer.code == http.StatusOK && answer.decoded(t)["spent_micros"] == 7000.0
	}, ledgerWait, tick, "last month's spend reaches the API")
	nothing := get(t, testServiceToken, monthSpendURL(uuid.NewString(), month))
	assert.InDelta(t, 0, nothing.decoded(t)["spent_micros"], 0, "a team with no usage spent 0")
}

func TestMonthSpend_RejectsABadMonth(t *testing.T) {
	t.Parallel()
	for _, month := range []string{"", "2026-13", "2026-1", "2026-11-01", "december"} {
		answer := get(t, testServiceToken, monthSpendURL(uuid.NewString(), month))
		assert.Equal(t, http.StatusBadRequest, answer.code, month)
		assert.Contains(t, answer.body, `"code":"invalid_request"`, month)
	}
	notATeam := get(t, testServiceToken, monthSpendURL("support", "2026-12"))
	assert.Equal(t, http.StatusBadRequest, notATeam.code)
}

// TestMonthSpend_RefusesAMissingOrWrongServiceToken: only services holding
// the service token may call; the admin token does not open the internal
// API, and no token reaches the logs.
func TestMonthSpend_RefusesAMissingOrWrongServiceToken(t *testing.T) {
	t.Parallel()
	port := freePort(t)
	var logs bytes.Buffer
	baseURL := startService(t, port, writeConfig(t, onPort(t, "test", port)), &logs)
	url := baseURL + "/internal/v1/teams/" + uuid.NewString() + "/month-spend?month=2026-12"
	const wrongToken = "e2e-wrong-service-token-0123456789abcd" //nolint:gosec // a made-up token
	for name, token := range map[string]string{"none": "", "wrong": wrongToken, "admin": testAdminToken} {
		answer := get(t, token, url)
		assert.Equal(t, http.StatusUnauthorized, answer.code, name)
		assert.Contains(t, answer.body, `"code":"invalid_service_token"`, name)
	}
	assert.Equal(t, http.StatusOK, get(t, testServiceToken, url).code)
	for _, token := range []string{wrongToken, testServiceToken, testAdminToken} {
		assert.NotContains(t, logs.String(), token)
	}
}

// TestMonthSpend_ResponseMatchesTheContract: each answer is what
// resources/contracts/http/usage-ledger-internal.v1.yaml promises, the
// contract llm-gateway's client is written against.
func TestMonthSpend_ResponseMatchesTheContract(t *testing.T) {
	t.Parallel()
	month := time.Now().UTC().Format("2006-01")
	tests := map[string]struct {
		url, token, schema string
		status             int
	}{
		"spend":     {monthSpendURL(uuid.NewString(), month), testServiceToken, "MonthSpend", http.StatusOK},
		"bad month": {monthSpendURL(uuid.NewString(), "2026-13"), testServiceToken, "ErrorResponse", http.StatusBadRequest},
		"no token":  {monthSpendURL(uuid.NewString(), month), "", "ErrorResponse", http.StatusUnauthorized},
	}
	for name, testCase := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			answer := get(t, testCase.token, testCase.url)
			require.Equal(t, testCase.status, answer.code, answer.body)
			body, err := jsonschema.UnmarshalJSON(strings.NewReader(answer.body))
			require.NoError(t, err)
			assert.NoError(t, contractSchema(t, testCase.schema).Validate(body), answer.body)
		})
	}
}

// contractSchema compiles one of the internal API contract's component
// schemas. OpenAPI 3.0 schemas are JSON Schema, give or take keywords such
// as nullable, which the compiler ignores.
func contractSchema(t *testing.T, name string) *jsonschema.Schema {
	t.Helper()
	const fileName = "usage-ledger-internal.v1.yaml"
	// An absolute URL, so the contract's $refs resolve the same on every OS.
	const location = "https://contracts.switchyard.local/http/" + fileName
	content, err := os.ReadFile(filepath.Join("..", "..", "resources", "contracts", "http", fileName))
	require.NoError(t, err)
	var document map[string]any
	require.NoError(t, yaml.Unmarshal(content, &document))
	compiler := jsonschema.NewCompiler()
	require.NoError(t, compiler.AddResource(location, document))
	schema, err := compiler.Compile(location + "#/components/schemas/" + name)
	require.NoError(t, err)
	return schema
}
