package app

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/TrueOpen/nexus/internal/chaincli"
	"github.com/TrueOpen/nexus/internal/workerquota"
)

// freezeReadTimeout bounds how long an offer waits for the open orders of a Worker's freeze.
const freezeReadTimeout = time.Second

// freezeCapRetry is how long the cap is not asked for again after a failed read, so that an endpoint
// that does not answer holds up one offer and not every candidate of it.
const freezeCapRetry = 5 * time.Second

// workerFreezeLimit reads how many more open orders a Worker may have while its pay is frozen or
// under review. The cap is a parameter of the chain and is read again every
// bondFloorParamsRefresh; not in every block, since that would add a read to most offers.
// Whatever cannot be read is no limit here: the order is offered and the chain decides.
type workerFreezeLimit struct {
	chain chaincli.WorkerFreezeReader
	log   *slog.Logger

	mu       sync.Mutex
	cap      uint32
	capAt    time.Time
	failedAt time.Time
}

// fill sets the freeze figures of facts for operator.
func (f *workerFreezeLimit) fill(ctx context.Context, operator string, facts *workerquota.Facts) {
	if f == nil {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, freezeReadTimeout)
	defer cancel()
	limit := f.readCap(ctx)
	if limit == 0 {
		return // no freeze rule on this chain, the usual case: nothing else is read
	}
	freeze, err := f.chain.QueryWorkerFreeze(ctx, operator)
	if err != nil {
		f.log.Warn("open orders of a Worker's freeze not read; the chain decides at record time", "operator", operator, "err", err)
		return
	}
	if freeze.Limited {
		facts.FreezeCap, facts.FreezeOrders = limit, freeze.OpenOrders
	}
}

func (f *workerFreezeLimit) readCap(ctx context.Context) uint32 {
	start := time.Now()
	f.mu.Lock()
	limit, at, failedAt := f.cap, f.capAt, f.failedAt
	f.mu.Unlock()
	if !at.IsZero() && start.Sub(at) < bondFloorParamsRefresh {
		return limit
	}
	if !failedAt.IsZero() && start.Sub(failedAt) < freezeCapRetry {
		return 0
	}
	fresh, err := f.chain.QueryFreezeInflightCap(ctx)
	f.mu.Lock()
	defer f.mu.Unlock()
	if err != nil {
		f.failedAt = time.Now()
		f.log.Warn("freeze_inflight_cap not read; the chain decides at record time", "err", err)
		return 0
	}
	f.failedAt = time.Time{}
	if !f.capAt.After(start) {
		f.cap, f.capAt = fresh, start
	}
	return f.cap
}
