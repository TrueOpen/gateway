package recorder

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"sync"
	"sync/atomic"
	"time"

	hubv1 "github.com/TrueOpen/nexus/gen/trueopen/hub/v1"
	stakebookv1 "github.com/TrueOpen/nexus/gen/trueopen/stakebook/v1"
	"github.com/TrueOpen/nexus/internal/chaincli"
	"github.com/TrueOpen/nexus/internal/dispatcher"
	"github.com/TrueOpen/nexus/internal/handraise"
)

// compensationRefreshBlocks is how often the compensation account is read again without an event
// that moves it.
const compensationRefreshBlocks = 20

// penaltyReadTimeout bounds one read of the penalty record.
const penaltyReadTimeout = 3 * time.Second

// GateConfig wires a Gate.
type GateConfig struct {
	// Keys is the service key check the gate extends.
	Keys dispatcher.Keys
	// Builder is this Builder's operator address.
	Builder string
	// Account reads this Builder's compensation account (QueryBuilderCompensationAccount).
	Account func(ctx context.Context) (*hubv1.BuilderCompensationAccountState, error)
	// MinBalance is builder_compensation_account_min_balance.
	MinBalance *big.Int
	// Penalty reads this Builder's penalty record, nil without one; optional.
	Penalty func(ctx context.Context) (*stakebookv1.GatewayPenaltyState, error)
	Log     *slog.Logger
}

// Gate is the dispatcher's Keys: the service key check, then this Builder's compensation
// account. Below builder_compensation_account_min_balance the chain refuses every record of the
// Builder whole, so the dispatcher takes no new order and issues no ticket, and the Recorder sends
// no record, until the account is funded. Until the account is read once no ticket is issued
// either, but records are still sent. A penalty that stopped this Builder ends new orders and
// tickets too; the records of orders it dispatched before are still sent.
type Gate struct {
	cfg GateConfig
	log *slog.Logger

	mu      sync.Mutex
	min     *big.Int
	balance *big.Int // nil until the account was read once
	readAt  uint64   // block height of the last read
	head    uint64
	stale   bool
	// watch asks for the penalty record at every block.
	watch   bool
	stopped uint64 // block height the last record read says a penalty stopped this Builder at, or 0

	reading atomic.Bool // a read of the penalty record is running
}

// NewGate builds a Gate; Refresh reads the account for the first time.
func NewGate(cfg GateConfig) *Gate {
	g := &Gate{cfg: cfg, log: cfg.Log, min: new(big.Int)}
	if g.log == nil {
		g.log = slog.New(slog.DiscardHandler)
	}
	if cfg.MinBalance != nil {
		g.min = new(big.Int).Set(cfg.MinBalance)
	}
	return g
}

// SetMinBalance replaces builder_compensation_account_min_balance after a params change.
func (g *Gate) SetMinBalance(min *big.Int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.min = new(big.Int).Set(min)
}

// CheckBuilderKey implements dispatcher.Keys: a key that cannot be confirmed first, then
// dispatcher.ErrGatewayStopped while a penalty stopped this Builder, then
// dispatcher.ErrCompensationBelowMin below the minimum (an account never read is unconfirmed),
// then a pending own rotation, under which the orders taken before it still dispatch.
func (g *Gate) CheckBuilderKey(ctx context.Context) error {
	err := g.cfg.Keys.CheckBuilderKey(ctx)
	if err != nil && !errors.Is(err, handraise.ErrBuilderRotationPending) {
		return err
	}
	if stopped := g.stoppedErr(); stopped != nil {
		return stopped
	}
	if compensation := g.compensationErr(); compensation != nil {
		return compensation
	}
	return err
}

// CortexRotation implements dispatcher.Keys.
func (g *Gate) CortexRotation(ctx context.Context, operator string) (uint64, error) {
	return g.cfg.Keys.CortexRotation(ctx, operator)
}

func (g *Gate) compensationErr() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	switch {
	case g.min.Sign() == 0:
		return nil
	case g.balance == nil:
		return dispatcher.ErrCompensationUnread
	case g.balance.Cmp(g.min) < 0:
		return fmt.Errorf("%w: balance %s, minimum %s", dispatcher.ErrCompensationBelowMin, g.balance, g.min)
	}
	return nil
}

// Refresh reads the compensation account. No account is a zero balance; a failed read keeps the
// last balance read.
func (g *Gate) Refresh(ctx context.Context) error {
	account, err := g.cfg.Account(ctx)
	balance := new(big.Int)
	switch {
	case errors.Is(err, chaincli.ErrNotFound):
	case err != nil:
		return fmt.Errorf("read builder compensation account: %w", err)
	default:
		if _, ok := balance.SetString(account.GetBalance().GetAtomicUnits(), 10); !ok || balance.Sign() < 0 {
			return fmt.Errorf("builder compensation account balance %q is not an amount", account.GetBalance().GetAtomicUnits())
		}
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.balance == nil || g.balance.Cmp(balance) != 0 {
		g.log.Info("builder compensation account read", "balance", balance, "minimum", g.min)
	}
	g.balance, g.readAt, g.stale = balance, g.head, false
	return nil
}

// WatchPenalty sets whether the penalty record is read at every block instead of every
// compensationRefreshBlocks blocks: while the chain penalizes faults of Builders.
func (g *Gate) WatchPenalty(on bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.watch = on
}

// RefreshPenalty reads whether a penalty stopped this Builder. A failed read keeps the last result.
func (g *Gate) RefreshPenalty(ctx context.Context) error {
	if g.cfg.Penalty == nil {
		return nil
	}
	penalty, err := g.cfg.Penalty(ctx)
	if err != nil {
		return err
	}
	stopped := penalty.GetStoppedSinceHeight()
	g.mu.Lock()
	defer g.mu.Unlock()
	switch {
	case stopped != 0 && g.stopped == 0:
		g.log.Error("a penalty stopped this Builder: it takes no new order; accepted orders are finished and recorded",
			"alert", "builder_stopped_by_penalty", "stopped_since_height", stopped, "pending_faults", penalty.GetPendingFaults(),
			"executed", penalty.GetExecutedCount(), "awaits_resume", penalty.GetAwaitsResume())
	case stopped == 0 && g.stopped != 0:
		g.log.Info("this Builder may dispatch again")
	}
	g.stopped = stopped
	return nil
}

func (g *Gate) stoppedErr() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.stopped == 0 {
		return nil
	}
	return fmt.Errorf("%w since height %d", dispatcher.ErrGatewayStopped, g.stopped)
}

// HandleChainEvent marks the account for a read at the next block when an event moved it: a
// funding, a paid compensation or a recorded dispatch fault of this Builder.
func (g *Gate) HandleChainEvent(ev chaincli.ChainEvent) {
	var builder string
	switch t := ev.Typed.(type) {
	case chaincli.BuilderCompensationFunded:
		builder = t.Builder
	case chaincli.DispatchCompensationPaid:
		builder = t.Builder
	case chaincli.BuilderDispatchFaultRecorded:
		builder = t.Builder
	default:
		return
	}
	if builder == g.cfg.Builder {
		g.markStale()
	}
}

func (g *Gate) markStale() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.stale = true
}

// onBlock reads the account when an event or a failed record asked for it, and every
// compensationRefreshBlocks blocks.
func (g *Gate) onBlock(ctx context.Context, height uint64) {
	g.mu.Lock()
	g.head = height
	due := g.stale || g.balance == nil || height >= g.readAt+compensationRefreshBlocks
	penaltyDue := g.watch || g.stopped != 0 || height%compensationRefreshBlocks == 0
	g.mu.Unlock()
	if penaltyDue && g.cfg.Penalty != nil && g.reading.CompareAndSwap(false, true) {
		// Not in the way of the records of this block.
		go func() {
			defer g.reading.Store(false)
			ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), penaltyReadTimeout)
			defer cancel()
			if err := g.RefreshPenalty(ctx); err != nil {
				g.log.Warn("penalty record of this Builder not read; the last one stays", "err", err)
			}
		}()
	}
	if !due {
		return
	}
	if err := g.Refresh(ctx); err != nil {
		g.log.Warn("builder compensation account not read", "err", err)
	}
}

// belowMin reports whether the account is known to be below the minimum. An account not read yet
// does not stop records: the chain decides, and a record not sent is a claim for sure.
func (g *Gate) belowMin() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.balance != nil && g.balance.Cmp(g.min) < 0
}
