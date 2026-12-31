package dispatcher

import (
	"context"
	"encoding/hex"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/TrueOpen/nexus/internal/dispatchdraw"
	"github.com/TrueOpen/nexus/internal/workerquota"
)

type pauseAll struct {
	model string
	only  string
}

func (p pauseAll) Paused(model, operator string, _ uint64) bool {
	return model == p.model && (p.only == "" || p.only == operator)
}

// While the chain pauses dispatch to every Worker that could take the order, Probe refuses it before
// anything is accepted; one Worker that is not paused is enough to take it.
func TestProbeRefusesAnOrderOfAPausedModel(t *testing.T) {
	e := newEnv(t)
	o := e.order(e.session(0xaa, 0), 0, 1)
	e.handraises.setRoot(0xd2, 2, op1, op3)
	model := hex.EncodeToString(testModel[:])
	e.d.SetV1PauseGate(pauseAll{model: model})
	err := e.d.Probe(context.Background(), o)
	if !errors.Is(err, dispatchdraw.ErrNoCapacity) || !strings.Contains(err.Error(), "dispatch to 2 of them is paused") {
		t.Fatalf("probe while paused = %v", err)
	}
	if free, paused := e.d.SlotCounter()(op1, testProfile); free != 0 || !paused {
		t.Fatalf("slots while paused = %d, %v", free, paused)
	}
	e.d.SetV1PauseGate(pauseAll{model: model, only: op1})
	if err := e.d.Probe(context.Background(), o); err != nil {
		t.Fatalf("probe with one Worker not paused = %v", err)
	}
	e.d.SetV1PauseGate(pauseAll{model: "00"})
	if err := e.d.Probe(context.Background(), o); err != nil {
		t.Fatalf("probe while another model is paused = %v", err)
	}
}

// Slots this Builder dispatched to since the root are not free, until the ticket is given back.
func TestProbeCountsSlotsDispatchedSinceTheRoot(t *testing.T) {
	e := newEnv(t)
	o := e.order(e.session(0xaa, 0), 0, 1)
	e.handraises.setRoot(0xd2, 1, op1)
	current, ok := e.handraises.Current(op1)
	if !ok {
		t.Fatal("no current handraise")
	}
	if free, paused := e.d.SlotCounter()(op1, testProfile); free != 1 || paused {
		t.Fatalf("slots before = %d, %v", free, paused)
	}
	now := e.clock.Now()
	ticket := fill32(0x51)
	e.d.slots.tryDispatch(op1, current, ticket, now.Add(time.Minute), now)
	if free, _ := e.d.SlotCounter()(op1, testProfile); free != 0 {
		t.Fatalf("slots after the dispatch = %d", free)
	}
	err := e.d.Probe(context.Background(), o)
	if !errors.Is(err, dispatchdraw.ErrNoCapacity) || !strings.Contains(err.Error(), "the slots of the other 1 are taken") {
		t.Fatalf("probe with the slot taken = %v", err)
	}
	e.d.slots.settle(op1, ticket[:], false)
	if err := e.d.Probe(context.Background(), o); err != nil {
		t.Fatalf("probe after the slot came back = %v", err)
	}
}

// A Worker the root does not admit, or not for the profile, has no slots to count.
func TestSlotCounterNeedsAnAdmittedLeaf(t *testing.T) {
	e := newEnv(t)
	e.handraises.setRoot(0xd2, 2, op1)
	count := e.d.SlotCounter()
	if free, _ := count(op3, testProfile); free != 0 {
		t.Fatalf("a Worker outside the root counts %d", free)
	}
	other := testProfile
	other.Version++
	if free, _ := count(op1, other); free != 0 {
		t.Fatalf("another profile counts %d", free)
	}
	e.handraises.mu.Lock()
	e.handraises.root.Leaves[0].Admitted = false
	e.handraises.mu.Unlock()
	if free, _ := e.d.SlotCounter()(op1, testProfile); free != 0 {
		t.Fatalf("a Worker not admitted counts %d", free)
	}
}

// A Worker the quota ledger holds as paused, or at the open order limit of its freeze, has no slot
// to count. Before any figure was read nothing is refused, and the Worker counts again after the
// chain lifted the limit although no order reached it meanwhile.
func TestProbeCountsNoSlotOfALimitedWorker(t *testing.T) {
	for name, tc := range map[string]struct {
		facts  workerquota.Facts
		paused bool
		text   string
	}{
		"freeze limit": {workerquota.Facts{FreezeCap: 20, FreezeOrders: 20}, false, "2 have all the open orders"},
		"paused":       {workerquota.Facts{Paused: true, PauseReasons: workerquota.PauseLateSubmission}, true, "dispatch to 2 of them is paused"},
	} {
		t.Run(name, func(t *testing.T) {
			e, src := quotaEnv(t)
			e.d.cfg.Quota = workerquota.New(src, workerquota.Options{Refresh: 2 * time.Second, Now: e.clock.Now})
			o := e.order(e.session(0xaa, 0), 0, 1)
			e.handraises.setRoot(0xd2, 2, op1, op3)
			src.set(op1, tc.facts)
			src.set(op3, tc.facts)
			if err := e.d.Probe(context.Background(), o); err != nil {
				t.Fatalf("probe before any figure was read = %v", err)
			}
			q := e.d.cfg.Quota.(*workerquota.Ledger)
			q.Check(context.Background(), op1, "", 1)
			if err := e.d.Probe(context.Background(), o); err != nil {
				t.Fatalf("probe with one Worker not limited = %v", err)
			}
			q.Check(context.Background(), op3, "", 1)
			err := e.d.Probe(context.Background(), o)
			if !errors.Is(err, dispatchdraw.ErrNoCapacity) || !strings.Contains(err.Error(), tc.text) {
				t.Fatalf("probe with both limited = %v", err)
			}
			if free, paused := e.d.SlotCounter()(op1, testProfile); free != 0 || paused != tc.paused {
				t.Fatalf("slots of the limited Worker = %d, %v", free, paused)
			}
			reads := src.reads()
			for range 100 {
				e.d.SlotCounter()(op1, testProfile)
				_ = e.d.Probe(context.Background(), o)
			}
			if n := src.reads() - reads; n != 0 {
				t.Fatalf("counting free slots read the chain %d times", n)
			}
			src.set(op1, workerquota.Facts{})
			e.clock.advance(5 * time.Second)
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan struct{})
			go func() { q.RunLimited(ctx); close(done) }()
			defer func() { cancel(); <-done }()
			for deadline := time.Now().Add(10 * time.Second); e.d.Probe(context.Background(), o) != nil; time.Sleep(time.Millisecond) {
				if time.Now().After(deadline) {
					t.Fatal("the Worker does not count again after the limit was lifted")
				}
			}
		})
	}
}

// The open orders left during a freeze bound the free slots shown.
func TestSlotCounterIsBoundedByTheFreezeLimit(t *testing.T) {
	e, src := quotaEnv(t)
	e.handraises.setRoot(0xd2, 1, op1)
	src.set(op1, workerquota.Facts{FreezeCap: 20, FreezeOrders: 19})
	q := e.d.cfg.Quota.(*workerquota.Ledger)
	q.Check(context.Background(), op1, "", 1)
	if free, _ := e.d.SlotCounter()(op1, testProfile); free != 1 {
		t.Fatalf("one open order left: %d slots", free)
	}
	q.Admit(context.Background(), op1, "out", 1, time.Minute)
	if free, paused := e.d.SlotCounter()(op1, testProfile); free != 0 || paused {
		t.Fatalf("the last open order is out: %d slots, paused %v", free, paused)
	}
}
