// Command usage-ledger runs Switchyard's usage ledger: it reads every
// gateway call's usage event from Kafka into PostgreSQL, keeps the daily
// spend totals, deletes old raw events, and serves the spend reports (admin
// API) and the month-spend API the gateway seeds its budgets from.
// It is the composition root: what the service opens and serves. Start-up
// and shutdown are go-service-kit's.
package main

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/hammadallauddin/go-service-kit/config"
	"github.com/hammadallauddin/go-service-kit/httpapi"
	"github.com/hammadallauddin/go-service-kit/httpclient"
	"github.com/hammadallauddin/go-service-kit/kafka"
	"github.com/hammadallauddin/go-service-kit/postgrespool"
	"github.com/hammadallauddin/go-service-kit/service"

	"github.com/switchyard-hq/usage-ledger/api/openapi"
	"github.com/switchyard-hq/usage-ledger/internal/app/retention"
	"github.com/switchyard-hq/usage-ledger/internal/infra/metrics"
	"github.com/switchyard-hq/usage-ledger/internal/infra/postgres"
	"github.com/switchyard-hq/usage-ledger/internal/infra/rest"
	"github.com/switchyard-hq/usage-ledger/internal/infra/usageconsumer"
	"github.com/switchyard-hq/usage-ledger/internal/integrations/teammanager"
	"github.com/switchyard-hq/usage-ledger/resources/database"
)

func main() { service.Main(definition()) }

// Run starts the usage ledger and serves until ctx is done; the e2e tests call
// it in place of main.
func Run(ctx context.Context, process service.Process) error {
	return service.Run(ctx, process, definition()) //nolint:wrapcheck // the error is main's last line
}

func definition() service.Definition[configuration] {
	return service.Definition[configuration]{
		Name: "usage-ledger", TracerName: "github.com/switchyard-hq/usage-ledger",
		MetricsNamespace: metrics.Namespace, Build: build,
	}
}

// build opens the database and the usage feed, and returns the ledger's API.
func build(ctx context.Context, runtime *service.Runtime, settings configuration) (http.Handler, error) {
	pool, err := postgrespool.OpenFor(ctx, runtime, settings.Database, database.Migrations())
	if err != nil {
		return nil, err //nolint:wrapcheck // the kit says what failed
	}
	ledger := postgres.NewLedger(pool, time.Now)
	ledgerMetrics := metrics.NewLedger(runtime.Registry)
	controllers, err := newControllers(runtime, settings, ledger, ledgerMetrics)
	if err != nil {
		return nil, err
	}

	runtime.Background(retention.New(ledgerMetrics.Pruner(ledger), retention.Options{
		Keep: settings.Retention.Keep, Every: settings.Retention.Every, BatchSize: settings.Retention.BatchSize,
	}, runtime.Logger).Run)
	if err := kafka.Consume(ctx, runtime, settings.Kafka, kafka.Subscription{
		Topic: usageconsumer.Topic, Group: usageconsumer.Group,
		Handle:    usageconsumer.New(ledgerMetrics.LedgerStore(ledger)).Handle,
		OnDiscard: func(ctx context.Context, _ kafka.Message, _ error) { ledgerMetrics.InvalidEvent(ctx) },
	}); err != nil {
		return nil, err //nolint:wrapcheck // the kit says what failed
	}
	return runtime.Handler(rest.Routes(controllers), service.API{
		Title: "Switchyard API", OpenAPI: openapi.Spec, WriteError: rest.WriteError,
	}), nil
}

// newControllers builds the HTTP controllers and the guards in front of them.
func newControllers(
	runtime *service.Runtime, settings configuration, ledger *postgres.Ledger, ledgerMetrics *metrics.Ledger,
) (rest.Controllers, error) {
	serviceToken, err := runtime.Secret(settings.InternalAPI.ServiceTokenEnv)
	if err != nil {
		return rest.Controllers{}, fmt.Errorf("internal_api: %w", err)
	}
	serviceAuth, err := httpapi.NewServiceAuth(serviceToken)
	if err != nil {
		return rest.Controllers{}, fmt.Errorf("internal_api: %w", err)
	}
	teamManager, err := httpclient.OpenFor(runtime, config.ServiceClient{
		BaseURL: settings.TeamManager.URL, ServiceTokenEnv: settings.InternalAPI.ServiceTokenEnv,
	})
	if err != nil {
		return rest.Controllers{}, fmt.Errorf("team_manager: %w", err)
	}
	adminToken, err := runtime.Secret(settings.AdminAPI.AdminTokenEnv)
	if err != nil {
		return rest.Controllers{}, fmt.Errorf("admin_api: %w", err)
	}
	adminAuth, err := rest.NewAdminAuth(adminToken, teammanager.NewSessions(teamManager),
		settings.AdminAPI.MaxFailures, ledgerMetrics, time.Now, runtime.Logger)
	if err != nil {
		return rest.Controllers{}, fmt.Errorf("admin_api: %w", err)
	}
	return rest.Controllers{
		SpendReports: rest.NewSpendReportsController(ledger, adminAuth, time.Now, runtime.Logger),
		MonthSpend:   rest.NewMonthSpendController(ledger, serviceAuth, runtime.Logger),
	}, nil
}
