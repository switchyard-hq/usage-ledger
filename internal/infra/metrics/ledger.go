// Package metrics turns what the usage ledger observes into Prometheus
// metrics. The app, rest and usageconsumer packages declare small observer
// interfaces; the types here implement them, so nothing outside this
// package imports Prometheus collectors.
package metrics

import (
	"context"
	"time"

	"github.com/hammadallauddin/go-service-kit/prometheusmetrics"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/switchyard-hq/usage-ledger/internal/domain/usage"
)

// Namespace prefixes every metric name, the same in each Switchyard service,
// so that dashboards and alerts read one name.
const Namespace = "switchyard"

// Results of reading one usage event into the ledger.
const (
	resultInserted  = "inserted"
	resultDuplicate = "duplicate"
	resultInvalid   = "invalid"
)

// Results of one retention run.
const (
	runDone    = "done"
	runSkipped = "skipped"
	runFailed  = "failed"
)

// storeBuckets span one fast insert (a millisecond) to a slow database (seconds).
func storeBuckets() []float64 {
	return []float64{0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5}
}

// Ledger holds the usage ledger's metrics: events read in, store errors and
// time, retention, and failed admin logins.
type Ledger struct {
	adminAuthFailures prometheus.Counter
	ledgerEvents      *prometheus.CounterVec // result
	ledgerErrors      prometheus.Counter
	ledgerStore       prometheus.Observer
	retentionDeleted  prometheus.Counter
	retentionRuns     *prometheus.CounterVec // result
}

// NewLedger registers the ledger's metrics on registry.
func NewLedger(registry prometheus.Registerer) *Ledger {
	factory := prometheusmetrics.NewFactoryIn(Namespace, registry)
	return &Ledger{
		adminAuthFailures: factory.Counter("admin_auth_failures_total",
			"Admin API requests with a missing or wrong admin token.").WithLabelValues(),
		ledgerEvents: factory.Counter("ledger_events_total",
			"Usage events read into the ledger, by result (inserted, duplicate, invalid).", "result"),
		ledgerErrors: factory.Counter("ledger_store_errors_total",
			"Failed attempts to store a usage event; the consumer retries them.").WithLabelValues(),
		ledgerStore: factory.Histogram("ledger_store_duration_seconds",
			"Time to store one usage event and its totals.", storeBuckets()).WithLabelValues(),
		retentionDeleted: factory.Counter("ledger_retention_deleted_total",
			"Raw usage events deleted by the retention job.").WithLabelValues(),
		retentionRuns: factory.Counter("ledger_retention_runs_total",
			"Retention runs, by result (done, skipped while another replica ran it, failed).", "result"),
	}
}

// InvalidEvent counts a usage event that failed its schema and was skipped.
func (l *Ledger) InvalidEvent(context.Context) {
	l.ledgerEvents.WithLabelValues(resultInvalid).Inc()
}

// RecordAuthFailure counts a failed admin login. The usage ledger keeps no
// audit log of its own (team-manager's holds the system's), so this is the
// whole record; it never fails.
func (l *Ledger) RecordAuthFailure(context.Context, string, time.Time) error {
	l.adminAuthFailures.Inc()
	return nil
}

// recorder stores one usage event; postgres.Ledger is one.
type recorder interface {
	Record(ctx context.Context, event usage.Event) (inserted bool, err error)
}

// LedgerStore counts and times what the ledger stores.
type LedgerStore struct {
	next    recorder
	metrics *Ledger
}

// LedgerStore wraps next.
func (l *Ledger) LedgerStore(next recorder) *LedgerStore {
	return &LedgerStore{next: next, metrics: l}
}

// Record stores event, counting the result and timing the store.
func (s *LedgerStore) Record(ctx context.Context, event usage.Event) (bool, error) {
	start := time.Now()
	inserted, err := s.next.Record(ctx, event)
	prometheusmetrics.ObserveDuration(ctx, s.metrics.ledgerStore, time.Since(start))
	switch {
	case err != nil:
		s.metrics.ledgerErrors.Inc()
	case inserted:
		s.metrics.ledgerEvents.WithLabelValues(resultInserted).Inc()
	default:
		s.metrics.ledgerEvents.WithLabelValues(resultDuplicate).Inc()
	}
	return inserted, err //nolint:wrapcheck // the wrapped store's own error
}

// pruner deletes old raw usage events; postgres.Ledger is one.
type pruner interface {
	Prune(ctx context.Context, cutoff time.Time, batch int) (deleted int64, ran bool, err error)
}

// Pruner counts what the retention job deletes.
type Pruner struct {
	next    pruner
	metrics *Ledger
}

// Pruner wraps next.
func (l *Ledger) Pruner(next pruner) *Pruner { return &Pruner{next: next, metrics: l} }

// Prune deletes, counting the run's result and the events deleted.
func (p *Pruner) Prune(ctx context.Context, cutoff time.Time, batch int) (int64, bool, error) {
	deleted, ran, err := p.next.Prune(ctx, cutoff, batch)
	p.metrics.retentionDeleted.Add(float64(deleted))
	switch {
	case err != nil:
		p.metrics.retentionRuns.WithLabelValues(runFailed).Inc()
	case !ran:
		p.metrics.retentionRuns.WithLabelValues(runSkipped).Inc()
	default:
		p.metrics.retentionRuns.WithLabelValues(runDone).Inc()
	}
	return deleted, ran, err //nolint:wrapcheck // the wrapped store's own error
}
