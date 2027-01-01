// Package retention keeps the ledger's raw usage events for a set period
// and deletes older ones, on a schedule. The daily totals that reports and
// budgets read are never deleted. Every replica runs the job; the store
// lets one at a time prune, so the others skip a round another is running.
package retention

import (
	"context"
	"log/slog"
	"time"
)

// Defaults for the zero values of Options.
const (
	DefaultKeep      = 90 * 24 * time.Hour
	DefaultEvery     = 24 * time.Hour
	DefaultBatchSize = 5000
)

// pruner deletes raw events older than cutoff, batch at a time; ran is
// false when another replica was pruning. postgres.Ledger is one.
type pruner interface {
	Prune(ctx context.Context, cutoff time.Time, batch int) (deleted int64, ran bool, err error)
}

// Options tunes a Job; zero values use the defaults.
type Options struct {
	Keep      time.Duration // how long raw events are kept
	Every     time.Duration // how often the job runs
	BatchSize int           // events deleted per statement
	Now       func() time.Time
}

// Job deletes raw usage events older than Keep, every Every.
type Job struct {
	store   pruner
	options Options
	log     *slog.Logger
}

// New returns a job over store.
func New(store pruner, options Options, log *slog.Logger) *Job {
	if options.Keep <= 0 {
		options.Keep = DefaultKeep
	}
	if options.Every <= 0 {
		options.Every = DefaultEvery
	}
	if options.BatchSize <= 0 {
		options.BatchSize = DefaultBatchSize
	}
	if options.Now == nil {
		options.Now = time.Now
	}
	return &Job{store: store, options: options, log: log}
}

// Run prunes once at start, then every Every, until ctx ends.
func (j *Job) Run(ctx context.Context) {
	ticker := time.NewTicker(j.options.Every)
	defer ticker.Stop()
	for {
		j.RunOnce(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// RunOnce deletes the raw events older than Keep and logs what it did.
func (j *Job) RunOnce(ctx context.Context) {
	start := j.options.Now()
	cutoff := start.Add(-j.options.Keep).UTC()
	deleted, ran, err := j.store.Prune(ctx, cutoff, j.options.BatchSize)
	attrs := []any{
		slog.Time("cutoff", cutoff), slog.Int64("deleted", deleted), slog.Duration("took", j.options.Now().Sub(start)),
	}
	switch {
	case err != nil && ctx.Err() == nil:
		j.log.ErrorContext(ctx, "usage retention failed", append(attrs, slog.Any("error", err))...)
	case err != nil:
		j.log.InfoContext(ctx, "usage retention stopped by shutdown", attrs...)
	case !ran:
		j.log.DebugContext(ctx, "usage retention skipped: another replica is running it")
	default:
		j.log.InfoContext(ctx, "usage retention done", attrs...)
	}
}
