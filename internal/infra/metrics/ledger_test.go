package metrics

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/switchyard-hq/usage-ledger/internal/domain/usage"
	"github.com/switchyard-hq/usage-ledger/internal/infra/usageconsumer"
)

var (
	errDatabaseDown                        = errors.New("database down")
	_               usageconsumer.Observer = (*Ledger)(nil)
)

// fakeStore answers every Record and Prune the same way.
type fakeStore struct {
	inserted bool
	deleted  int64
	ran      bool
	err      error
}

func (f fakeStore) Record(context.Context, usage.Event) (bool, error) { return f.inserted, f.err }

func (f fakeStore) Prune(context.Context, time.Time, int) (int64, bool, error) {
	return f.deleted, f.ran, f.err
}

func TestLedgerMetrics_CountsDuplicates(t *testing.T) {
	t.Parallel()
	metrics := NewLedger(prometheus.NewRegistry())
	for _, store := range []fakeStore{{inserted: true}, {inserted: false}, {err: errDatabaseDown}} {
		_, _ = metrics.LedgerStore(store).Record(t.Context(), usage.Event{})
	}
	metrics.InvalidEvent(t.Context())

	assert.InDelta(t, 1, testutil.ToFloat64(metrics.ledgerEvents.WithLabelValues(resultInserted)), 0)
	assert.InDelta(t, 1, testutil.ToFloat64(metrics.ledgerEvents.WithLabelValues(resultDuplicate)), 0)
	assert.InDelta(t, 1, testutil.ToFloat64(metrics.ledgerEvents.WithLabelValues(resultInvalid)), 0)
	assert.InDelta(t, 1, testutil.ToFloat64(metrics.ledgerErrors), 0, "an error is neither inserted nor duplicate")
}

func TestLedgerMetrics_CountsRetention(t *testing.T) {
	t.Parallel()
	metrics := NewLedger(prometheus.NewRegistry())
	stores := []fakeStore{{deleted: 7, ran: true}, {ran: false}, {deleted: 2, ran: true, err: errDatabaseDown}}
	for _, store := range stores {
		_, _, _ = metrics.Pruner(store).Prune(t.Context(), time.Now(), 100)
	}
	assert.InDelta(t, 9, testutil.ToFloat64(metrics.retentionDeleted), 0)
	assert.InDelta(t, 1, testutil.ToFloat64(metrics.retentionRuns.WithLabelValues(runDone)), 0)
	assert.InDelta(t, 1, testutil.ToFloat64(metrics.retentionRuns.WithLabelValues(runSkipped)), 0)
	assert.InDelta(t, 1, testutil.ToFloat64(metrics.retentionRuns.WithLabelValues(runFailed)), 0)
}

func TestLedgerMetrics_CountsAdminAuthFailures(t *testing.T) {
	t.Parallel()
	metrics := NewLedger(prometheus.NewRegistry())
	require.NoError(t, metrics.RecordAuthFailure(t.Context(), "10.0.0.1", time.Now()))
	require.NoError(t, metrics.RecordAuthFailure(t.Context(), "10.0.0.2", time.Now()))
	assert.InDelta(t, 2, testutil.ToFloat64(metrics.adminAuthFailures), 0)
}
