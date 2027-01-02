//go:build e2e

// Package main_test is the usage ledger's end-to-end spec: the real Run over
// PostgreSQL and Kafka in containers. This file holds the harness and the
// startup scenarios; every other file covers the use case it is named after.
package main_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/hammadallauddin/go-service-kit/containertest"
	"github.com/hammadallauddin/go-service-kit/service"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	main "github.com/switchyard-hq/usage-ledger/cmd/usage-ledger"
)

const (
	// waitFor bounds each eventual check.
	waitFor = 5 * time.Second
	// stopWait bounds a shutdown: draining may take 1s, and sending the last
	// traces and logs 5s when nothing receives them.
	stopWait = 15 * time.Second
	// startupWait bounds a service's startup.
	startupWait = 15 * time.Second
	// ledgerWait bounds how long a usage event takes to reach the ledger. It
	// is longer than waitFor: instances the tests start join and leave the
	// ledger's consumer group, and a rebalance can take a few heartbeats.
	ledgerWait = 15 * time.Second
	// requestTimeout bounds one HTTP call from a test.
	requestTimeout = 10 * time.Second
	// tick is how often an eventual check polls.
	tick = 20 * time.Millisecond
	// testProfilePort must match server.port in configuration-test.yaml.
	testProfilePort = "18080"
	// testProfileKafkaPort must match kafka.brokers in configuration-test.yaml.
	testProfileKafkaPort = 19092
	// testProfileTeamManagerPort must match team_manager.url in configuration-test.yaml.
	testProfileTeamManagerPort = "18079"
	// testSession is the one console session somebody is signed in with.
	testSession = "SESSIONOFOMAR"
	// usageTopic is the topic llm-gateway publishes usage events to.
	usageTopic = "switchyard.usage.v1"
	// postgresImage must match the switchyard-platform repo's deploy/compose.yaml.
	postgresImage = "postgres:19-alpine"
	// testAdminToken and testServiceToken are the tokens the service under
	// test gets.
	testAdminToken   = "e2e-admin-token-0123456789abcdefghij"  //nolint:gosec // a made-up token for the test service
	testServiceToken = "e2e-service-token-0123456789abcdefghi" //nolint:gosec // a made-up token for the test service
	// containerTimeout bounds starting and stopping the containers.
	containerTimeout = 3 * time.Minute
)

var errRunStopped = errors.New("the service stopped before it was healthy")

// Set once by TestMain, then only read.
var (
	// serviceURL is the base URL of the service TestMain starts.
	serviceURL string //nolint:gochecknoglobals // see above
	// databaseURL and kafkaBroker reach the containers, so scenarios can
	// publish usage and check what the ledger wrote.
	databaseURL string //nolint:gochecknoglobals // see above
	kafkaBroker string //nolint:gochecknoglobals // see above
)

func TestMain(m *testing.M) {
	os.Exit(runE2E(m))
}

// runE2E does what main.Run does in production, for the e2e tests, and
// returns the exit code.
func runE2E(m *testing.M) int {
	// 1. Resources: PostgreSQL, and Kafka with the usage topic the gateway
	// would have created.
	stopContainers, err := startContainers()
	if err != nil {
		fmt.Fprintln(os.Stderr, "e2e:", err)
		return 1
	}
	defer stopContainers()

	stopTeamManager, err := startTeamManager()
	if err != nil {
		fmt.Fprintln(os.Stderr, "e2e:", err)
		return 1
	}
	defer stopTeamManager()

	// 2. Config: the shipped test profile, which points at those resources;
	// secrets come from testEnv.
	args := []string{"-config", shipped("test")}

	// 3. Start the service and wait until it is healthy.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- main.Run(ctx, service.Process{LogOutput: io.Discard, Args: args, Getenv: testEnv}) }()
	serviceURL = "http://127.0.0.1:" + testProfilePort
	if err := waitHealthy(serviceURL, done); err != nil {
		fmt.Fprintln(os.Stderr, "e2e: start the service:", err)
		return 1
	}

	// 4. Run the scenarios.
	code := m.Run()

	// 5. Graceful shutdown: Run must return nil soon after its context ends.
	cancel()
	select {
	case err := <-done:
		if err != nil {
			fmt.Fprintln(os.Stderr, "e2e: the service did not stop cleanly:", err)
			code = 1
		}
	case <-time.After(waitFor):
		fmt.Fprintln(os.Stderr, "e2e: the service did not stop within", waitFor)
		code = 1
	}
	return code
}

// startContainers starts PostgreSQL and Kafka, creates the usage topic, and
// returns a function that removes them.
func startContainers() (func(), error) {
	ctx, cancel := context.WithTimeout(context.Background(), containerTimeout)
	defer cancel()
	database, err := tcpostgres.Run(ctx, postgresImage,
		tcpostgres.WithDatabase("usage_ledger"), tcpostgres.BasicWaitStrategies())
	if err != nil {
		return nil, fmt.Errorf("start postgres: %w", err)
	}
	stopDatabase := func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), containerTimeout)
		defer stopCancel()
		_ = database.Terminate(stopCtx)
	}
	if databaseURL, err = database.ConnectionString(ctx, "sslmode=disable"); err != nil {
		stopDatabase()
		return nil, fmt.Errorf("postgres dsn: %w", err)
	}
	kafka, err := containertest.StartKafka(ctx, testProfileKafkaPort)
	if err != nil {
		stopDatabase()
		return nil, err
	}
	kafkaBroker = kafka.Addr
	stop := func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), containerTimeout)
		defer stopCancel()
		_ = kafka.Stop(stopCtx)
		stopDatabase()
	}
	if err := createUsageTopic(ctx); err != nil {
		stop()
		return nil, err
	}
	return stop, nil
}

// startTeamManager plays team-manager's session check, as its contract
// says: only testSession belongs to someone. It returns a function that
// stops it.
func startTeamManager() (func(), error) {
	listener, err := net.Listen("tcp", "127.0.0.1:"+testProfileTeamManagerPort)
	if err != nil {
		return nil, fmt.Errorf("start team-manager: %w", err)
	}
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var check struct {
			Session string `json:"session"`
		}
		switch err := json.NewDecoder(r.Body).Decode(&check); {
		case r.Method+" "+r.URL.Path != "POST /internal/v1/session-check" || err != nil:
			w.WriteHeader(http.StatusBadRequest)
		case r.Header.Get("Authorization") != "Bearer "+testServiceToken:
			w.WriteHeader(http.StatusUnauthorized)
		case check.Session == testSession:
			_, _ = io.WriteString(w, `{"person":{"id":"`+uuid.NewString()+`","email":"omar@example.com","role":"member"}}`)
		default:
			_, _ = io.WriteString(w, `{"person":null}`)
		}
	}))
	_ = server.Listener.Close()
	server.Listener = listener
	server.Start()
	return server.Close, nil
}

// createUsageTopic creates the usage topic as llm-gateway does at startup.
func createUsageTopic(ctx context.Context) error {
	client, err := kgo.NewClient(kgo.SeedBrokers(kafkaBroker))
	if err != nil {
		return fmt.Errorf("kafka admin client: %w", err)
	}
	defer client.Close()
	response, err := kadm.NewClient(client).CreateTopic(ctx, 3, 1, nil, usageTopic)
	if err == nil {
		err = response.Err
	}
	if err != nil {
		return fmt.Errorf("create the usage topic: %w", err)
	}
	return nil
}

// testEnv is the environment the service under test reads secrets from.
func testEnv(name string) string {
	switch name {
	case "DATABASE_URL":
		return databaseURL
	case "SWITCHYARD_ADMIN_TOKEN":
		return testAdminToken
	case "SWITCHYARD_SERVICE_TOKEN":
		return testServiceToken
	default:
		return ""
	}
}

// usageEvent is one gateway call's usage, as llm-gateway publishes it.
type usageEvent struct {
	SchemaVersion    int       `json:"schema_version"`
	EventID          string    `json:"event_id"`
	RequestID        string    `json:"request_id"`
	TeamID           string    `json:"team_id"`
	KeyID            string    `json:"key_id"`
	Provider         string    `json:"provider"`
	Model            string    `json:"model"`
	PromptTokens     int       `json:"prompt_tokens"`
	CompletionTokens int       `json:"completion_tokens"`
	ReasoningTokens  int       `json:"reasoning_tokens"`
	CostMicros       int64     `json:"cost_micros"`
	UsageEstimated   bool      `json:"usage_estimated"`
	Status           int       `json:"status"`
	LatencyMS        int64     `json:"latency_ms"`
	FallbackCount    int       `json:"fallback_count"`
	Streamed         bool      `json:"streamed"`
	OccurredAt       time.Time `json:"occurred_at"`
}

// newUsageEvent is a successful call by keyID of teamID, now, costing cost.
func newUsageEvent(teamID, keyID string, cost int64) usageEvent {
	return usageEvent{
		SchemaVersion: 1, EventID: uuid.Must(uuid.NewV7()).String(), RequestID: uuid.NewString(),
		TeamID: teamID, KeyID: keyID, Provider: "gemini", Model: "gemini-3.6-flash",
		PromptTokens: 12, CompletionTokens: 5, CostMicros: cost, Status: http.StatusOK,
		LatencyMS: 40, OccurredAt: time.Now().UTC().Truncate(time.Microsecond),
	}
}

// publish writes events to the usage topic, keyed by team as the gateway
// keys them.
func publish(t *testing.T, events ...usageEvent) {
	t.Helper()
	producer, err := kgo.NewClient(kgo.SeedBrokers(kafkaBroker), kgo.DefaultProduceTopic(usageTopic))
	require.NoError(t, err)
	t.Cleanup(producer.Close)
	records := make([]*kgo.Record, 0, len(events))
	for _, event := range events {
		value, err := json.Marshal(event)
		require.NoError(t, err)
		records = append(records, &kgo.Record{Key: []byte(event.TeamID), Value: value})
	}
	require.NoError(t, producer.ProduceSync(t.Context(), records...).FirstErr())
}

// publishRaw writes value to the usage topic as is.
func publishRaw(t *testing.T, value string) {
	t.Helper()
	producer, err := kgo.NewClient(kgo.SeedBrokers(kafkaBroker), kgo.DefaultProduceTopic(usageTopic))
	require.NoError(t, err)
	t.Cleanup(producer.Close)
	require.NoError(t, producer.ProduceSync(t.Context(), &kgo.Record{Value: []byte(value)}).FirstErr())
}

// openDatabase connects to the e2e database, to check what the ledger wrote.
func openDatabase(t *testing.T) *pgxpool.Pool {
	t.Helper()
	pool, err := pgxpool.New(t.Context(), databaseURL)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	return pool
}

// reply is an HTTP response, read in full.
type reply struct {
	code int
	body string
}

// decoded is the reply's JSON body.
func (r reply) decoded(t *testing.T) map[string]any {
	t.Helper()
	var body map[string]any
	require.NoError(t, json.Unmarshal([]byte(r.body), &body), r.body)
	return body
}

// testClient is the e2e tests' HTTP client: a stuck call fails its test
// within requestTimeout instead of holding the suite until its deadline.
var testClient = &http.Client{Timeout: requestTimeout} //nolint:gochecknoglobals // shared, safe for concurrent use

// get sends a GET with token as the bearer token (none if empty). A
// connection error returns the zero reply, so eventual checks can poll.
func get(t *testing.T, token, url string) reply {
	t.Helper()
	request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, http.NoBody)
	require.NoError(t, err)
	if token != "" {
		request.Header.Set("Authorization", "Bearer "+token)
	}
	response, err := testClient.Do(request)
	if err != nil {
		t.Logf("GET %s: %v", url, err)
		return reply{}
	}
	defer func() { _ = response.Body.Close() }()
	data, err := io.ReadAll(response.Body)
	require.NoError(t, err)
	return reply{code: response.StatusCode, body: string(data)}
}

// adminGet calls the admin API of the service TestMain started.
func adminGet(t *testing.T, path string) reply {
	t.Helper()
	return get(t, testAdminToken, serviceURL+path)
}

// waitHealthy polls baseURL/health until it answers 200, Run returns
// (on done), or startupWait passes.
func waitHealthy(baseURL string, done <-chan error) error {
	deadline := time.NewTimer(startupWait)
	defer deadline.Stop()
	ticker := time.NewTicker(tick)
	defer ticker.Stop()
	for !healthy(baseURL) {
		select {
		case err := <-done:
			return fmt.Errorf("%w: %w", errRunStopped, err)
		case <-deadline.C:
			return fmt.Errorf("no healthy answer from %s within %s", baseURL, startupWait)
		case <-ticker.C:
		}
	}
	return nil
}

// healthy reports whether baseURL/health answers 200.
func healthy(baseURL string) bool {
	request, err := http.NewRequestWithContext(context.Background(), http.MethodGet, baseURL+"/health", nil)
	if err != nil {
		return false
	}
	response, err := testClient.Do(request)
	if err != nil {
		return false
	}
	_ = response.Body.Close()
	return response.StatusCode == http.StatusOK
}

// startService runs another instance of the service, with the config at
// path, until the test ends, when it requires a clean shutdown. It returns
// the base URL.
func startService(t *testing.T, port, path string, logs io.Writer) string {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- main.Run(ctx, service.Process{LogOutput: logs, Args: []string{"-config", path}, Getenv: testEnv})
	}()
	baseURL := "http://127.0.0.1:" + port
	require.NoError(t, waitHealthy(baseURL, done))
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			assert.NoError(t, err, "Run returns nil after a clean shutdown")
		case <-time.After(stopWait):
			t.Error("Run did not stop after cancel")
		}
	})
	return baseURL
}

// shipped is the path of a profile's config file in the repository.
func shipped(profile string) string {
	return filepath.Join("..", "..", "resources", "config", "configuration-"+profile+".yaml")
}

// writeConfig writes a config file and returns its path.
func writeConfig(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "configuration-test.yaml")
	require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
	return path
}

// freePort returns a port nothing listens on.
func freePort(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	_, port, err := net.SplitHostPort(listener.Addr().String())
	require.NoError(t, err)
	require.NoError(t, listener.Close())
	return port
}

// onPort is a shipped profile moved to port, with pprof off and the e2e
// Kafka broker (the database comes from DATABASE_URL in testEnv).
func onPort(t *testing.T, profile, port string) string {
	t.Helper()
	content, err := os.ReadFile(shipped(profile))
	require.NoError(t, err)
	config := regexp.MustCompile(`(?m)^(\s*port:).*$`).ReplaceAllString(string(content), "${1} "+port)
	config = regexp.MustCompile(`(?m)^(\s*debug_port:).*$`).ReplaceAllString(config, "${1} 0")
	return regexp.MustCompile(`(?m)^(\s*brokers:).*$`).ReplaceAllString(config, "${1} ["+kafkaBroker+"]")
}

func TestE2E_ShippedConfigsAreValid(t *testing.T) {
	t.Parallel()
	port := freePort(t)
	startService(t, port, writeConfig(t, onPort(t, "local", port)), io.Discard)
}

func TestE2E_LogsWithTheConfiguredNameAndNoSecrets(t *testing.T) {
	t.Parallel()
	port := freePort(t)
	config := strings.Replace(onPort(t, "test", port), "name: usage-ledger", "name: usage-ledger-e2e", 1)
	config = strings.Replace(config, "level: warn", "level: info", 1)
	var logs bytes.Buffer
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	args := []string{"-config", writeConfig(t, config)}
	go func() { done <- main.Run(ctx, service.Process{LogOutput: &logs, Args: args, Getenv: testEnv}) }()
	require.NoError(t, waitHealthy("http://127.0.0.1:"+port, done))
	require.Equal(t, http.StatusOK, get(t, "", "http://127.0.0.1:"+port+"/metrics").code)
	require.Equal(t, http.StatusNotFound, get(t, "", "http://127.0.0.1:"+port+"/nope").code)
	cancel()
	require.NoError(t, <-done)

	var listening map[string]any // read only after Run returned
	for line := range bytes.Lines(logs.Bytes()) {
		var entry map[string]any
		require.NoError(t, json.Unmarshal(line, &entry))
		if entry["msg"] == "listening" {
			listening = entry
		}
	}
	require.NotNil(t, listening, logs.String())
	assert.Equal(t, "usage-ledger-e2e", listening["service"])
	for _, secret := range []string{testAdminToken, testServiceToken, databaseURL} {
		assert.NotContains(t, logs.String(), secret, "secrets are never logged")
	}
	assert.Contains(t, logs.String(), `"/nope"`, "requests are logged")
	assert.NotContains(t, logs.String(), `"/health"`, "probes are not")
	assert.NotContains(t, logs.String(), `"/metrics"`, "nor are scrapes")
}

func TestE2E_RejectsBadConfig(t *testing.T) {
	t.Parallel()
	valid := onPort(t, "test", "8080")
	configFile := func(content string) []string { return []string{"-config", writeConfig(t, content)} }
	replaced := func(old, replacement string) []string {
		return configFile(strings.Replace(valid, old, replacement, 1))
	}
	weak := func(variable string) func(string) string {
		return func(name string) string {
			if name == variable {
				return "short"
			}
			return testEnv(name)
		}
	}
	tests := map[string]struct {
		args    []string
		getenv  func(string) string
		wantErr string
	}{
		"missing file":   {args: []string{"-config", filepath.Join(t.TempDir(), "absent.yaml")}, wantErr: "read config"},
		"unknown key":    {args: configFile(valid + "providers: []\n"), wantErr: "providers"},
		"no name":        {args: replaced("name: usage-ledger", "name: \"\""), wantErr: "service.name"},
		"bad level":      {args: replaced("level: warn", "level: loud"), wantErr: "log.level"},
		"no port":        {args: replaced("port: 8080", "port: 0"), wantErr: "server.port"},
		"bad drain":      {args: replaced("drain_timeout: 1s", "drain_timeout: -1s"), wantErr: "server.drain_timeout"},
		"bad traces URL": {args: replaced(`traces_url: ""`, "traces_url: tempo:4318"), wantErr: "telemetry.traces_url"},
		"bad proxy CIDR": {
			args: replaced("server:\n", "server:\n  trusted_proxies: [edge]\n"), wantErr: "server.trusted_proxies",
		},
		"no team-manager": {
			args: replaced("url: http://localhost:18079", `url: ""`), wantErr: "team_manager.url",
		},
		"no brokers": {args: replaced("brokers: ["+kafkaBroker+"]", "brokers: []"), wantErr: "kafka.brokers is required"},
		"no service token": {
			args:    replaced("service_token_env: SWITCHYARD_SERVICE_TOKEN", `service_token_env: ""`),
			wantErr: "internal_api.service_token_env is required",
		},
		"negative retention": {args: replaced("keep: 2160h", "keep: -1h"), wantErr: "retention.keep must not be negative"},
		"pool sizes": {
			args:    replaced("min_conns: 0", "min_conns: 9"),
			wantErr: "database.min_conns must not exceed database.max_conns",
		},
		"weak admin token":   {args: configFile(valid), getenv: weak("SWITCHYARD_ADMIN_TOKEN"), wantErr: "admin_api"},
		"weak service token": {args: configFile(valid), getenv: weak("SWITCHYARD_SERVICE_TOKEN"), wantErr: "internal_api"},
		"no database url": {
			args: configFile(valid), wantErr: "DATABASE_URL",
			getenv: func(name string) string {
				if name == "DATABASE_URL" {
					return ""
				}
				return testEnv(name)
			},
		},
		"unknown flag":    {args: []string{"-port", "80"}, wantErr: "parse flags"},
		"stray argument":  {args: append(configFile(valid), "extra"), wantErr: "unexpected arguments"},
		"profile default": {args: nil, wantErr: "resources/config/configuration-local.yaml"},
	}
	for name, testCase := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			getenv := testCase.getenv
			if getenv == nil {
				getenv = testEnv
			}
			// A config that is valid by mistake would serve until stopped:
			// the timeout turns that into a failure, not a hang.
			ctx, cancel := context.WithTimeout(t.Context(), waitFor)
			defer cancel()
			err := main.Run(ctx, service.Process{LogOutput: io.Discard, Args: testCase.args, Getenv: getenv})
			require.ErrorContains(t, err, testCase.wantErr)
		})
	}
}

// TestE2E_ShutdownTurnsReadinessOffBeforeStopping: after shutdown starts,
// the service keeps serving for server.shutdown_delay with /ready at 503, so
// load balancers stop sending traffic before connections are refused; then
// Run returns nil.
func TestE2E_ShutdownTurnsReadinessOffBeforeStopping(t *testing.T) {
	t.Parallel()
	port := freePort(t)
	config := strings.Replace(onPort(t, "test", port), "shutdown_delay: 0s", "shutdown_delay: 1s", 1)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	args := []string{"-config", writeConfig(t, config)}
	go func() { done <- main.Run(ctx, service.Process{LogOutput: io.Discard, Args: args, Getenv: testEnv}) }()
	baseURL := "http://127.0.0.1:" + port
	require.NoError(t, waitHealthy(baseURL, done))
	require.Equal(t, http.StatusOK, get(t, "", baseURL+"/ready").code)

	cancel()
	require.Eventually(t, func() bool {
		return get(t, "", baseURL+"/ready").code == http.StatusServiceUnavailable
	}, waitFor, tick, "/ready turns 503 once shutdown starts")
	assert.Equal(t, http.StatusOK, get(t, "", baseURL+"/health").code, "still serving during the delay")

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(waitFor):
		t.Fatal("Run did not stop after the shutdown delay")
	}
	assert.Equal(t, 0, get(t, "", baseURL+"/health").code, "connections are refused after shutdown")
}

// TestE2E_ServesItsDocsAndMetrics: the OpenAPI spec, Swagger UI and the
// Prometheus metrics, with the ledger's series under their usual names.
func TestE2E_ServesItsDocsAndMetrics(t *testing.T) {
	t.Parallel()
	spec := get(t, "", serviceURL+"/openapi.yaml")
	require.Equal(t, http.StatusOK, spec.code)
	assert.Contains(t, spec.body, "/internal/v1/teams/{team_id}/month-spend")
	docs := get(t, "", serviceURL+"/docs")
	require.Equal(t, http.StatusOK, docs.code)
	assert.Contains(t, docs.body, `url: "/openapi.yaml"`, "Swagger UI loads the spec")

	metrics := get(t, "", serviceURL+"/metrics")
	require.Equal(t, http.StatusOK, metrics.code)
	// Series that exist from startup; ledger_events_total appears with the first event.
	for _, series := range []string{"switchyard_ledger_store_errors_total", "switchyard_http_requests_total"} {
		assert.Contains(t, metrics.body, series)
	}
	assert.Equal(t, http.StatusNotFound, get(t, "", serviceURL+"/v1/chat/completions").code, "the gateway is elsewhere")
}
