package ops

import (
	"context"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/TrueOpen/nexus/internal/chaincli"
	"github.com/TrueOpen/nexus/internal/opsmetrics"
)

const (
	feeCoverInterval = 5 * time.Second
	feeCoverTimeout  = 3 * time.Second
	// Intake closes when not even feeCoverClose of the largest transactions can be sent, and opens
	// again only at feeCoverOpen.
	feeCoverClose, feeCoverOpen = 1, 2
)

// FeeCover refuses new orders while this Builder could not get their records on chain: its fee-free
// gas allowance is used up and its balance does not pay for a transaction either. An order without
// a record is work a GPU node is not paid for. Accepted orders go on, as in a drain.
type FeeCover struct {
	read    func(context.Context) (chaincli.FeeCover, error)
	metrics *opsmetrics.Registry
	log     *slog.Logger
	closed  atomic.Bool
}

// NewFeeCover checks with read once Run runs; it is open until then. A nil *FeeCover is always open.
func NewFeeCover(read func(context.Context) (chaincli.FeeCover, error), metrics *opsmetrics.Registry, log *slog.Logger) *FeeCover {
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	return &FeeCover{read: read, metrics: metrics, log: log}
}

// Closed reports whether new work must be refused.
func (f *FeeCover) Closed() bool { return f != nil && f.closed.Load() }

// Run checks until ctx ends.
func (f *FeeCover) Run(ctx context.Context) {
	if f == nil {
		return
	}
	ticker := time.NewTicker(feeCoverInterval)
	defer ticker.Stop()
	for {
		f.check(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// check leaves the last answer in place while the chain cannot be read.
func (f *FeeCover) check(ctx context.Context) {
	readCtx, cancel := context.WithTimeout(ctx, feeCoverTimeout)
	defer cancel()
	cover, err := f.read(readCtx)
	if err != nil {
		if ctx.Err() == nil {
			f.log.Warn("the fee-free allowance and the balance could not be read; order intake stays as it is", "closed", f.closed.Load(), "err", err)
		}
		return
	}
	needed := uint64(feeCoverClose)
	if f.closed.Load() {
		needed = feeCoverOpen
	}
	closed := !cover.Covers(needed)
	if f.closed.Swap(closed) == closed {
		return
	}
	if closed {
		f.metrics.Inc(opsmetrics.CounterIntakeChanges, IntakeClosed)
		f.log.Error("order intake closed: the fee-free gas allowance is used up and the balance does not pay for a transaction; accepted orders go on",
			"available_gas", cover.AvailableGas, "balance", cover.Balance, "needed", cover.TxFee)
		return
	}
	f.metrics.Inc(opsmetrics.CounterIntakeChanges, IntakeOpen)
	f.log.Info("order intake opened: transactions can be sent again", "available_gas", cover.AvailableGas, "balance", cover.Balance)
}
