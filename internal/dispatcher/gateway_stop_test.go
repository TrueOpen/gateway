package dispatcher

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/TrueOpen/nexus/internal/dispatchdraw"
	"github.com/TrueOpen/nexus/internal/inflight"
)

func (e *env) stopByPenalty() {
	e.keys.mu.Lock()
	defer e.keys.mu.Unlock()
	e.keys.builderErr = fmt.Errorf("%w since height 9", ErrGatewayStopped)
}

// A Builder that a penalty stopped takes no new order.
func TestStoppedBuilderTakesNoOrder(t *testing.T) {
	e := newEnv(t)
	o := e.order(e.session(0xaa, 0), 0, 1)
	e.stopByPenalty()
	if err := e.d.Probe(context.Background(), o); !errors.Is(err, dispatchdraw.ErrNoCapacity) {
		t.Fatalf("probe = %v", err)
	}
	e.dispatch(o)
	if n := len(e.streams.offers()); n != 0 {
		t.Fatalf("%d offers while stopped", n)
	}
	if got := e.observer.snapshot().failed; len(got) != 1 || !errors.Is(got[0], dispatchdraw.ErrNoCapacity) || !errors.Is(got[0], ErrGatewayStopped) {
		t.Fatalf("failed = %v", got)
	}
	if got := e.ledgerState(o); got != inflight.StateFailed {
		t.Fatalf("ledger state = %s", got)
	}
}

// The Worker that accepts a ticket from before the stop is recorded: the chain takes the record of
// such an order, and the Worker is owed for its work.
func TestStoppedBuilderFinishesAnOpenTicket(t *testing.T) {
	e := newEnv(t)
	s := e.session(0xaa, 0)
	e.dispatch(e.order(s, 0, 1))
	e.stopByPenalty()
	e.accept()
	if n := len(e.recorder.recorded()); n != 1 {
		t.Fatalf("%d records, want 1", n)
	}
	if got := e.observer.snapshot(); len(got.accepted) != 1 || len(got.failed) != 0 {
		t.Fatalf("accepted %v, failed %v", got.accepted, got.failed)
	}
}

// A refused ticket is not followed by another one after the stop.
func TestStoppedBuilderIssuesNoFurtherTicket(t *testing.T) {
	e := newEnv(t)
	o := e.order(e.session(0xaa, 0), 0, 1)
	e.dispatch(o)
	e.stopByPenalty()
	e.reject()
	if n := len(e.streams.offers()); n != 1 {
		t.Fatalf("%d offers, want 1", n)
	}
	if got := e.ledgerState(o); got != inflight.StateFailed {
		t.Fatalf("ledger state = %s", got)
	}
}

// Once the chain announced a height for wrong draws, no switch changes the order of Workers any
// more, also after the height was cleared.
func TestAnnouncedDrawHeightTurnsTheSwitchesOff(t *testing.T) {
	e := newEnv(t)
	e.d.cfg.Dispatch.EnableNonblockingSticky = true
	e.d.cfg.Dispatch.EnablePrefixAffinity = true
	e.d.cfg.Dispatch.BillingDemotion.Enabled = true
	e.d.cfg.BillingDemoter = pausedDemoter{}
	on := func() [3]bool {
		return [3]bool{e.d.nonblockingSticky(), e.d.prefixAffinity(), e.d.billingDemotionActive()}
	}
	params := e.params
	e.d.SetParams(params)
	if on() != [3]bool{true, true, true} {
		t.Fatalf("switches without a height = %v", on())
	}
	params.DrawFaultHeight = 1_000_000
	e.d.SetParams(params)
	if on() != [3]bool{} {
		t.Fatalf("switches with a height = %v", on())
	}
	e.dispatch(e.order(e.session(0xaa, 0), 0, 1))
	if got := operatorsOf(e.streams.offers()); len(got) != 1 || got[0] != op7 {
		t.Fatalf("offers = %v, want the first of the draw", got)
	}
	params.DrawFaultHeight = 0
	e.d.SetParams(params)
	if on() != [3]bool{} {
		t.Fatalf("switches after the height was cleared = %v", on())
	}
}

// pausedDemoter pauses every Worker.
type pausedDemoter struct{}

func (pausedDemoter) WorkerBillingPriority(string, string, uint64) (uint32, bool) { return 0, true }
