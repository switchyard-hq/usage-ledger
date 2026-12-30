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
	"net"
	"net/http"
	"os"
	"os/signal"
	"runtime/debug"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/switchyard-hq/usage-ledger/internal/app/retention"
	"github.com/switchyard-hq/usage-ledger/internal/infra/metrics"
	"github.com/switchyard-hq/usage-ledger/internal/infra/postgres"
	"github.com/switchyard-hq/usage-ledger/internal/infra/rest"
	"github.com/switchyard-hq/usage-ledger/internal/infra/usageconsumer"
	"github.com/switchyard-hq/usage-ledger/internal/integrations/teammanager"
	"github.com/switchyard-hq/usage-ledger/internal/platform"
	"github.com/switchyard-hq/usage-ledger/resources/database"
)

const (
	// binaryName names the flag set and the error logged when no config
	// (and so no service name) could be loaded.
	binaryName = "usage-ledger"
	// telemetryFlushTimeout bounds how long shutdown waits for buffered
	// traces and logs to send.
	telemetryFlushTimeout = 5 * time.Second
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

// Run starts the usage ledger and serves until ctx is done, logging to
// logOutput. args may hold -config <path>; without it the PROFILE env var
// picks the file. getenv supplies secrets. The steps, in order:
//
//  1. Configuration, telemetry (traces and logs over OTLP, a metrics
//     registry) and the logger. A configuration error is returned, not
//     logged, because the logger is built from it.
//  2. Resources: PostgreSQL (migrated when configured) and the Kafka group
//     consumer (openResources).
//  3. Services, each given the resources it needs (newServices).
//  4. The HTTP server; pprof on the debug port, when set.
//  5. Background work (the usage consumer, the retention job) starts beside
//     the server.
//  6. Serve, then shut down gracefully; stop the background work once
//     requests have drained; close the resources.
func Run(ctx context.Context, logOutput io.Writer, args []string, getenv func(string) string) error {
	settings, err := loadConfiguration(args, getenv)
	if err != nil {
		return err
	}
	telemetry, err := platform.SetupTelemetry(ctx, settings.Service.Name, version(), settings.Telemetry.endpoints())
	if err != nil {
		return err
	}
	logger := platform.NewLogger(logOutput, settings.Service.Name, version(), settings.Log.Level,
		telemetryHandlers(telemetry)...)
	defer flushTelemetry(ctx, telemetry, logger)
	registry := platform.NewMetricsRegistry()
	ledgerMetrics := metrics.NewLedger(registry)
	tracing := rest.Tracing{Tracer: telemetry.Tracer.Tracer(tracerName), Propagator: telemetry.Propagator}

	outside, err := openResources(ctx, settings, logger, getenv)
	if err != nil {
		return err
	}
	defer outside.close()

	ledgerServices, err := newServices(settings, outside, logger, getenv, ledgerMetrics, tracing)
	if err != nil {
		return err
	}
	health := platform.NewHealth(outside.ready)
	controllers := ledgerServices.controllers(health)
	controllers.Metrics = rest.NewMetricsController(platform.MetricsHandler(registry))
	controllers.Requests = metrics.NewHTTP(registry)
	server := newServer(settings.Server, rest.NewHandler(logger, controllers))
	debugDone, err := serveDebug(ctx, settings.Server)
	if err != nil {
		return err
	}
	defer func() { <-debugDone }()
	stopBackground := ledgerServices.startBackground(ctx)

	logger.Info("listening", slog.Int("port", settings.Server.Port), slog.String("config", settings.source))
	err = serve(ctx, server, health, settings.Server)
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
	dsn, err := platform.LoadSecret(getenv, settings.Database.DSNEnv)
	if err != nil {
		return fmt.Errorf("database: %w", err)
	}
	if r.databasePool, err = platform.OpenPostgres(ctx, dsn, platform.PostgresPool{
		MaxConns: settings.Database.MaxConns, MinConns: settings.Database.MinConns,
	}); err != nil {
		return err
	}
	if settings.Database.Migrate {
		applied, err := platform.MigratePostgres(ctx, r.databasePool, database.Migrations())
		if err != nil {
			return err
		}
		logger.Info("database migrated", slog.Int("applied", applied))
	}
	r.usageFeed, err = platform.NewKafkaGroupConsumer(ctx, settings.Kafka.Brokers, settings.Service.Name,
		platform.KafkaGroup{Name: usageconsumer.Group, Topic: usageconsumer.Topic})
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
	serviceAuth  *rest.ServiceAuth
	tracing      rest.Tracing
	logger       *slog.Logger
}

// newServices builds the services, injecting the resources each one needs.
func newServices(
	settings configuration, outside *resources, logger *slog.Logger, getenv func(string) string,
	ledgerMetrics *metrics.Ledger, tracing rest.Tracing,
) (services, error) {
	serviceToken, err := platform.LoadSecret(getenv, settings.InternalAPI.ServiceTokenEnv)
	if err != nil {
		return services{}, fmt.Errorf("internal_api: %w", err)
	}
	adminToken, err := platform.LoadSecret(getenv, settings.AdminAPI.AdminTokenEnv)
	if err != nil {
		return services{}, fmt.Errorf("admin_api: %w", err)
	}
	adminAuth, err := rest.NewAdminAuth(adminToken, teammanager.NewSessions(settings.TeamManager.URL, serviceToken),
		settings.AdminAPI.MaxFailures, ledgerMetrics, time.Now, logger)
	if err != nil {
		return services{}, fmt.Errorf("admin_api: %w", err)
	}
	serviceAuth, err := rest.NewServiceAuth(serviceToken)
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
func (s services) controllers(health *platform.Health) rest.Controllers {
	return rest.Controllers{
		Health:       rest.NewHealthController(health),
		Docs:         rest.NewDocsController(),
		SpendReports: rest.NewSpendReportsController(s.ledger, s.adminAuth, time.Now, s.logger),
		MonthSpend:   rest.NewMonthSpendController(s.ledger, s.serviceAuth, s.logger),
		Tracing:      s.tracing,
	}
}

// startBackground starts the usage consumer and the retention job beside
// the server and returns a function that stops them and waits. They get a
// context of their own, so usage keeps being recorded while requests drain
// after ctx ends.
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

// telemetryHandlers is the extra log handler that exports logs, when on.
func telemetryHandlers(telemetry *platform.Telemetry) []slog.Handler {
	if telemetry.LogHandler == nil {
		return nil
	}
	return []slog.Handler{telemetry.LogHandler}
}

// flushTelemetry sends the traces and logs still buffered, within
// telemetryFlushTimeout, even after ctx has ended.
func flushTelemetry(ctx context.Context, telemetry *platform.Telemetry, logger *slog.Logger) {
	flushCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), telemetryFlushTimeout)
	defer cancel()
	if err := telemetry.Shutdown(flushCtx); err != nil {
		logger.Warn("telemetry not all sent before shutdown", slog.Any("error", err))
	}
}

// serveDebug serves pprof on the debug port until ctx ends; the returned
// channel closes when it has stopped. With no debug port it is closed at
// once. Listening happens before it returns, so a port in use fails
// startup.
func serveDebug(ctx context.Context, settings serverConfiguration) (<-chan struct{}, error) {
	done := make(chan struct{})
	if settings.DebugPort == 0 {
		close(done)
		return done, nil
	}
	debugServer := &http.Server{
		Addr: ":" + strconv.Itoa(settings.DebugPort), Handler: platform.DebugHandler(),
		ReadHeaderTimeout: settings.ReadHeaderTimeout,
	}
	var listenConfig net.ListenConfig
	listener, err := listenConfig.Listen(ctx, "tcp", debugServer.Addr)
	if err != nil {
		return nil, fmt.Errorf("debug port: %w", err)
	}
	go func() {
		defer close(done)
		_ = platform.Serve(ctx, debugServer, listener, settings.DrainTimeout)
	}()
	return done, nil
}

// newServer builds the HTTP server from the server block.
func newServer(settings serverConfiguration, handler http.Handler) *http.Server {
	return &http.Server{
		Addr:              ":" + strconv.Itoa(settings.Port),
		Handler:           platform.RealIP(settings.trustedProxies(), handler),
		ReadHeaderTimeout: settings.ReadHeaderTimeout,
		IdleTimeout:       settings.IdleTimeout,
	}
}

// serve runs server until ctx is done, then shuts down gracefully: /ready
// turns 503 and the server keeps serving for the shutdown delay, so load
// balancers stop sending traffic first; then in-flight requests get the
// drain timeout to finish.
func serve(ctx context.Context, server *http.Server, health *platform.Health, settings serverConfiguration) error {
	serving, stopServing := context.WithCancel(context.WithoutCancel(ctx))
	defer stopServing()
	go func() {
		select {
		case <-ctx.Done():
		case <-serving.Done():
			return // the server stopped by itself
		}
		health.SetNotReady()
		delay := time.NewTimer(settings.ShutdownDelay)
		defer delay.Stop()
		<-delay.C
		stopServing()
	}()
	if err := platform.ListenAndServe(serving, server, settings.DrainTimeout); err != nil {
		return fmt.Errorf("serve: %w", err)
	}
	return nil
}

// version is the VCS revision the binary was built from, or "dev".
func version() string {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return "dev"
	}
	for _, setting := range info.Settings {
		if setting.Key == "vcs.revision" {
			return setting.Value
		}
	}
	return "dev"
}
