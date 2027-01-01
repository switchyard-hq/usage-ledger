// Command usage-ledger runs Switchyard's usage ledger: it reads every
// gateway call's usage event from Kafka into PostgreSQL, keeps the daily
// spend totals, deletes old raw events, and serves the spend reports (admin
// API) and the month-spend API the gateway seeds its budgets from.
//
// This file is the composition root: it opens every resource the service
// uses, injects them into the services, builds the HTTP server, and owns
// startup and graceful shutdown. Business logic never goes here.
package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/switchyard-hq/go-service-kit/buildinfo"
	"github.com/switchyard-hq/go-service-kit/httpapi"
	"github.com/switchyard-hq/go-service-kit/httpserver"
	"github.com/switchyard-hq/go-service-kit/logging"
	"github.com/switchyard-hq/go-service-kit/postgrespool"
	"github.com/switchyard-hq/go-service-kit/prometheusmetrics"
	"github.com/switchyard-hq/go-service-kit/secret"
	"github.com/switchyard-hq/go-service-kit/telemetry"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/switchyard-hq/usage-ledger/internal/app/retention"
	"github.com/switchyard-hq/usage-ledger/internal/infra/metrics"
	"github.com/switchyard-hq/usage-ledger/internal/infra/postgres"
	"github.com/switchyard-hq/usage-ledger/internal/infra/rest"
	"github.com/switchyard-hq/usage-ledger/internal/infra/usageconsumer"
	"github.com/switchyard-hq/usage-ledger/internal/integrations/teammanager"
	"github.com/switchyard-hq/usage-ledger/resources/database"
)

const (
	// binaryName names the flag set and the error logged when no config
	// (and so no service name) could be loaded.
	binaryName = "usage-ledger"
	// tracerName is the instrumentation scope of the service's spans.
	tracerName = "github.com/switchyard-hq/usage-ledger"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	if err := Run(ctx, os.Stdout, os.Args[1:], os.Getenv); err != nil {
		slog.New(slog.NewJSONHandler(os.Stderr, nil)).Error(binaryName+" stopped", slog.Any("error", err))
		stop() // os.Exit skips deferred calls
		os.Exit(1)
	}
	stop()
}

// Run starts the usage ledger and serves until ctx is done, then drains: requests
// finish first, background work stops next, resources close last. args may
// hold -config <path>, else PROFILE picks the file; getenv supplies secrets.
// A configuration error is returned, not logged: the logger is built from it.
func Run(ctx context.Context, logOutput io.Writer, args []string, getenv func(string) string) error {
	settings, err := loadConfiguration(args, getenv)
	if err != nil {
		return err
	}
	serviceTelemetry, err := telemetry.Setup(ctx, settings.Service.Name, buildinfo.Version(), settings.Telemetry)
	if err != nil {
		return err
	}
	logger := logging.New(logOutput, settings.Service.Name, buildinfo.Version(), settings.Log.Level,
		serviceTelemetry.LogHandlers...)
	defer serviceTelemetry.Flush(ctx, logger)
	registry := prometheusmetrics.NewRegistry()
	ledgerMetrics := metrics.NewLedger(registry)
	tracing := httpapi.Tracing{Tracer: serviceTelemetry.Tracer.Tracer(tracerName), Propagator: serviceTelemetry.Propagator}

	outside, err := openResources(ctx, settings, logger, getenv)
	if err != nil {
		return err
	}
	defer outside.close()

	ledgerServices, err := newServices(settings, outside, logger, getenv, ledgerMetrics, tracing)
	if err != nil {
		return err
	}
	health := httpserver.NewHealth(outside.ready)
	controllers := ledgerServices.controllers(health)
	controllers.Metrics = rest.NewMetricsController(prometheusmetrics.Handler(registry))
	controllers.Requests = prometheusmetrics.NewHTTP(registry, prometheusmetrics.AdminRequestBuckets())
	debugDone, err := httpserver.ServeDebug(ctx, settings.Server)
	if err != nil {
		return err
	}
	defer func() { <-debugDone }()
	stopBackground := ledgerServices.startBackground(ctx)

	logger.Info("listening", slog.Int("port", settings.Server.Port), slog.String("config", settings.source))
	err = httpserver.Serve(ctx, settings.Server, rest.NewHandler(logger, controllers), health)
	stopBackground()
	if err != nil {
		return err
	}
	logger.Info("stopped cleanly")
	return nil
}

// resources are the outside systems the usage ledger talks to, opened once
// in openResources and closed in close, in reverse order.
type resources struct {
	// databasePool is the ledger's own PostgreSQL database.
	databasePool *pgxpool.Pool
	// usageFeed reads the usage topic as a member of the ledger's consumer
	// group, so replicas share its partitions.
	usageFeed *kgo.Client
}

// openResources opens the database (migrating it when configured) and the
// Kafka consumer; if one fails, the ones already open are closed.
func openResources(
	ctx context.Context, settings configuration, logger *slog.Logger, getenv func(string) string,
) (*resources, error) {
	opened := &resources{}
	if err := opened.open(ctx, settings, logger, getenv); err != nil {
		opened.close()
		return nil, err
	}
	return opened, nil
}

func (r *resources) open(
	ctx context.Context, settings configuration, logger *slog.Logger, getenv func(string) string,
) error {
	dsn, err := secret.Load(getenv, settings.Database.DSNEnv)
	if err != nil {
		return fmt.Errorf("database: %w", err)
	}
	if r.databasePool, err = postgrespool.Open(ctx, dsn, postgrespool.Size{
		MaxConns: settings.Database.MaxConns, MinConns: settings.Database.MinConns,
	}); err != nil {
		return err
	}
	if settings.Database.Migrate {
		applied, err := postgrespool.Migrate(ctx, r.databasePool, database.Migrations())
		if err != nil {
			return err
		}
		logger.Info("database migrated", slog.Int("applied", applied))
	}
	r.usageFeed, err = usageconsumer.JoinGroup(ctx, settings.Kafka.Brokers, settings.Service.Name)
	return err
}

// ready is the readiness check: the database answers.
func (r *resources) ready(ctx context.Context) error {
	if err := r.databasePool.Ping(ctx); err != nil {
		return fmt.Errorf("database: %w", err)
	}
	return nil
}

// close releases the resources, in reverse order of opening.
func (r *resources) close() {
	if r.usageFeed != nil {
		r.usageFeed.Close()
	}
	if r.databasePool != nil {
		r.databasePool.Close()
	}
}

// services are the usage ledger's use cases, each built from the resources
// it needs.
type services struct {
	// ledger holds every call's usage and the spend totals reports read.
	ledger *postgres.Ledger
	// usageConsumer records each usage event in the ledger.
	usageConsumer *usageconsumer.Consumer
	// retentionJob deletes the ledger's old raw events.
	retentionJob *retention.Job
	adminAuth    *rest.AdminAuth
	serviceAuth  *httpapi.ServiceAuth
	tracing      httpapi.Tracing
	logger       *slog.Logger
}

// newServices builds the services, injecting the resources each one needs.
func newServices(
	settings configuration, outside *resources, logger *slog.Logger, getenv func(string) string,
	ledgerMetrics *metrics.Ledger, tracing httpapi.Tracing,
) (services, error) {
	serviceToken, err := secret.Load(getenv, settings.InternalAPI.ServiceTokenEnv)
	if err != nil {
		return services{}, fmt.Errorf("internal_api: %w", err)
	}
	adminToken, err := secret.Load(getenv, settings.AdminAPI.AdminTokenEnv)
	if err != nil {
		return services{}, fmt.Errorf("admin_api: %w", err)
	}
	adminAuth, err := rest.NewAdminAuth(adminToken, teammanager.NewSessions(settings.TeamManager.URL, serviceToken),
		settings.AdminAPI.MaxFailures, ledgerMetrics, time.Now, logger)
	if err != nil {
		return services{}, fmt.Errorf("admin_api: %w", err)
	}
	serviceAuth, err := httpapi.NewServiceAuth(serviceToken)
	if err != nil {
		return services{}, fmt.Errorf("internal_api: %w", err)
	}
	ledger := postgres.NewLedger(outside.databasePool, time.Now)
	return services{
		ledger: ledger,
		usageConsumer: usageconsumer.NewConsumer(outside.usageFeed, ledgerMetrics.LedgerStore(ledger),
			usageconsumer.ConsumerOptions{
				Observer: ledgerMetrics, Tracer: tracing.Tracer, Propagator: tracing.Propagator,
			}, logger),
		retentionJob: retention.New(ledgerMetrics.Pruner(ledger), retention.Options{
			Keep: settings.Retention.Keep, Every: settings.Retention.Every, BatchSize: settings.Retention.BatchSize,
		}, logger),
		adminAuth:   adminAuth,
		serviceAuth: serviceAuth,
		tracing:     tracing,
		logger:      logger,
	}, nil
}

// controllers builds the HTTP controllers over the services.
func (s services) controllers(health *httpserver.Health) rest.Controllers {
	return rest.Controllers{
		Health:       rest.NewHealthController(health),
		Docs:         rest.NewDocsController(),
		SpendReports: rest.NewSpendReportsController(s.ledger, s.adminAuth, time.Now, s.logger),
		MonthSpend:   rest.NewMonthSpendController(s.ledger, s.serviceAuth, s.logger),
		Tracing:      s.tracing,
	}
}

// startBackground starts the usage consumer and the retention job, and returns
// a function that stops them. They outlive ctx, so usage is recorded while
// requests drain.
func (s services) startBackground(ctx context.Context) (stop func()) {
	backgroundCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	var workers sync.WaitGroup
	workers.Go(func() { s.usageConsumer.Run(backgroundCtx) })
	workers.Go(func() { s.retentionJob.Run(backgroundCtx) })
	return func() {
		cancel()
		workers.Wait()
	}
}
