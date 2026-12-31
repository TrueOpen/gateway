package app

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/TrueOpen/nexus/internal/chaincli"
	"github.com/TrueOpen/nexus/internal/config"
	"github.com/TrueOpen/nexus/internal/workerquota"
)

type freezeChain struct {
	quotaChain
	cap       uint32
	capErr    error
	freeze    chaincli.WorkerFreeze
	freezeErr error
	capReads  int
	reads     int
}

func (c *freezeChain) QueryFreezeInflightCap(context.Context) (uint32, error) {
	c.capReads++
	return c.cap, c.capErr
}

func (c *freezeChain) QueryWorkerFreeze(ctx context.Context, _ string) (chaincli.WorkerFreeze, error) {
	c.reads++
	if _, bounded := ctx.Deadline(); !bounded {
		return chaincli.WorkerFreeze{}, errors.New("the read has no time limit")
	}
	return c.freeze, c.freezeErr
}

// The open orders of a freeze reach the dispatcher's decision with the chain's own cap. A read that
// fails is no limit, and without the rule or while the Worker is paused the freeze is not read.
func TestWorkerFreezeLimitReadsTheChain(t *testing.T) {
	limited := func(open uint32) chaincli.WorkerFreeze { return chaincli.WorkerFreeze{Limited: true, OpenOrders: open} }
	down := errors.New("endpoint unavailable")
	for name, tc := range map[string]struct {
		chain  freezeChain
		reason string
		reads  int
	}{
		"below the cap":               {chain: freezeChain{cap: 3, freeze: limited(2)}, reads: 1},
		"at the cap":                  {chain: freezeChain{cap: 3, freeze: limited(3)}, reason: workerquota.ReasonFreezeLimit, reads: 1},
		"not frozen, orders left":     {chain: freezeChain{cap: 3, freeze: chaincli.WorkerFreeze{OpenOrders: 3}}, reads: 1},
		"no freeze rule":              {chain: freezeChain{freeze: limited(3)}},
		"cap not read":                {chain: freezeChain{cap: 3, capErr: down, freeze: limited(3)}},
		"freeze not read":             {chain: freezeChain{cap: 3, freeze: limited(3), freezeErr: down}, reads: 1},
		"paused, whatever the freeze": {chain: freezeChain{quotaChain: quotaChain{quota: chaincli.WorkerQuota{DispatchPaused: true}}, cap: 3, freeze: limited(3)}, reason: workerquota.ReasonPaused},
	} {
		chain := tc.chain
		q, _, _ := workerQuota(orderDispatchDeps{Config: config.DispatchConfig{WorkerQuotaRefreshMs: 60_000}, HubChain: &chain,
			Log: slog.New(slog.NewTextHandler(io.Discard, nil))}, &orderDispatch{})
		d := q.Admit(context.Background(), "w", "o1", 1, time.Minute)
		if d.OK != (tc.reason == "") || d.Reason != tc.reason || chain.reads != tc.reads {
			t.Errorf("%s: %+v after %d reads, want reason %q after %d", name, d, chain.reads, tc.reason, tc.reads)
		}
	}
}

// The cap is kept between reads. After a failed one there is no limit, and it is not asked for again at once.
func TestFreezeCapIsKept(t *testing.T) {
	chain := &freezeChain{cap: 3}
	f := &workerFreezeLimit{chain: chain, log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	ctx := context.Background()
	if a, b := f.readCap(ctx), f.readCap(ctx); a != 3 || b != 3 || chain.capReads != 1 {
		t.Fatalf("cap %d, %d after %d reads", a, b, chain.capReads)
	}
	f.capAt = f.capAt.Add(-bondFloorParamsRefresh)
	chain.capErr = errors.New("endpoint unavailable")
	if a, b := f.readCap(ctx), f.readCap(ctx); a != 0 || b != 0 || chain.capReads != 2 {
		t.Fatalf("cap %d, %d after a failed read (%d reads)", a, b, chain.capReads)
	}
	chain.cap, chain.capErr = 5, nil
	f.failedAt = f.failedAt.Add(-freezeCapRetry)
	if got := f.readCap(ctx); got != 5 {
		t.Fatalf("cap %d after a change", got)
	}
}

// With a Hub and a Task Chain of their own, the freeze is read from the Task Chain.
func TestFreezeIsReadFromTheTaskChain(t *testing.T) {
	limited := chaincli.WorkerFreeze{Limited: true, OpenOrders: 3}
	hub, tasks := &freezeChain{}, &freezeChain{cap: 3, freeze: limited}
	q, _, _ := workerQuota(orderDispatchDeps{Config: config.DispatchConfig{WorkerQuotaRefreshMs: 60_000}, HubChain: hub, TaskChain: tasks,
		Log: slog.New(slog.NewTextHandler(io.Discard, nil))}, &orderDispatch{})
	if d := q.Admit(context.Background(), "w", "o1", 1, time.Minute); d.Reason != workerquota.ReasonFreezeLimit || hub.capReads != 0 {
		t.Fatalf("%+v after %d reads of the Hub", d, hub.capReads)
	}
}
