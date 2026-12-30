package dispatcher

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/TrueOpen/wire/dispatch"
	"google.golang.org/protobuf/proto"

	taskv1 "github.com/TrueOpen/nexus/gen/trueopen/task/v1"
	"github.com/TrueOpen/nexus/internal/chaincli"
	"github.com/TrueOpen/nexus/internal/dispatchdraw"
	"github.com/TrueOpen/nexus/internal/inflight"
)

// nextEpoch is the epoch after testEpoch, whose first height a retry of an exhausted sequence
// waits for.
var nextEpoch = dispatchdraw.Epoch{Number: testEpoch.Number + 1, ReferenceHeight: (testEpoch.Number + 1) * testEpochLength,
	Seed: testEpoch.Seed, SnapshotID: testEpoch.SnapshotID}

// A retry of a sequence whose walk passed its last member in this epoch would fail at once: the
// cursor continues across rounds. Probe refuses it before its input is stored, as NO_CAPACITY
// naming the first height of the next epoch, from which a re-signed retry is drawn afresh.
func TestProbeRefusesARetryPastTheLastMember(t *testing.T) {
	e := newEnv(t)
	e.d.SetParams(Params{MaxSkips: 10, Sticky: e.params.Sticky, MaxRosterBytes: testRosterCap, MaxDrawAttempts: 64})
	s := e.session(0xaa, 0)
	o := e.order(s, 0, 1)
	e.dispatch(o)
	for range 3 {
		e.reject()
	}
	if e.ledgerState(o) != inflight.StateFailed {
		t.Fatal("not failed")
	}
	retry := e.order(s, 0, 2)
	err := e.d.Probe(context.Background(), retry)
	var exhausted *dispatchdraw.EpochExhaustedError
	if !errors.Is(err, dispatchdraw.ErrNoCapacity) || !errors.As(err, &exhausted) {
		t.Fatalf("probe = %v", err)
	}
	if exhausted.Epoch != testEpoch.Number || exhausted.RetryHeight != nextEpoch.ReferenceHeight {
		t.Fatalf("exhausted = %+v", exhausted)
	}
	want := fmt.Sprintf("%v: epoch %d: no member of the order is left after rank 3 of 3 (attempts: 0 timed out, 0 unreachable, 3 rejected); dispatchable_height=%d",
		dispatchdraw.ErrNoCapacity, testEpoch.Number, nextEpoch.ReferenceHeight)
	if err.Error() != want {
		t.Fatalf("probe = %q\nwant    %q", err, want)
	}

	// Re-signed in the next epoch, the retry restarts the order.
	e.drawer.mu.Lock()
	e.drawer.epoch = nextEpoch
	e.drawer.mu.Unlock()
	if err := e.d.Probe(context.Background(), retry); err != nil {
		t.Fatalf("probe in the next epoch = %v", err)
	}
}

// The refusal tells an order nobody answered in time from one the Workers rejected: every member
// of the order timed out here, and the reason says so.
func TestProbeRetryRefusalNamesTimeouts(t *testing.T) {
	e := newEnv(t)
	e.d.SetParams(Params{MaxSkips: 10, Sticky: e.params.Sticky, MaxRosterBytes: testRosterCap, MaxDrawAttempts: 64})
	s := e.session(0xaa, 0)
	o := e.order(s, 0, 1)
	e.dispatch(o)
	e.reject()
	for range 2 {
		_, ticket, _ := e.lastOffer()
		e.clock.advance(time.Duration(ticket.GetAcceptDeadlineMs()-uint64(e.clock.Now().UnixMilli())) * time.Millisecond)
	}
	if e.ledgerState(o) != inflight.StateFailed {
		t.Fatal("not failed")
	}
	err := e.d.Probe(context.Background(), e.order(s, 0, 2))
	want := fmt.Sprintf("%v: epoch %d: no member of the order is left after rank 3 of 3 (attempts: 2 timed out, 0 unreachable, 1 rejected); dispatchable_height=%d",
		dispatchdraw.ErrNoCapacity, testEpoch.Number, nextEpoch.ReferenceHeight)
	if err == nil || err.Error() != want {
		t.Fatalf("probe = %v\nwant    %q", err, want)
	}
}

// A retry of a sequence that failed past max_skips in this epoch would fail at once too: the skip
// count continues across rounds.
func TestProbeRefusesARetryPastMaxSkips(t *testing.T) {
	e := newEnv(t)
	e.d.SetParams(Params{MaxSkips: 0, Sticky: e.params.Sticky, MaxRosterBytes: testRosterCap, MaxDrawAttempts: 64})
	s := e.session(0xaa, 0)
	o := e.order(s, 0, 1)
	e.dispatch(o)
	e.reject()
	if e.ledgerState(o) != inflight.StateFailed {
		t.Fatal("not failed")
	}
	retry := e.order(s, 0, 2)
	err := e.d.Probe(context.Background(), retry)
	var exhausted *dispatchdraw.EpochExhaustedError
	if !errors.As(err, &exhausted) || exhausted.RetryHeight != nextEpoch.ReferenceHeight {
		t.Fatalf("probe = %v", err)
	}
	want := fmt.Sprintf("%v: epoch %d: the attempts of the sequence took 1 skips, past max_skips 0 (attempts: 0 timed out, 0 unreachable, 1 rejected); dispatchable_height=%d",
		dispatchdraw.ErrNoCapacity, testEpoch.Number, nextEpoch.ReferenceHeight)
	if err.Error() != want {
		t.Fatalf("probe = %q\nwant    %q", err, want)
	}

	// A raised max_skips lets the retry continue.
	e.d.SetParams(e.params)
	if err := e.d.Probe(context.Background(), retry); err != nil {
		t.Fatalf("probe under a raised max_skips = %v", err)
	}
}

// A retry that still has members left, or that a binding change restarts, is not refused, and a
// height that cannot be read leaves the answer without one.
func TestProbeRetryRefusalOnlyWhenCertain(t *testing.T) {
	e := newEnv(t)
	e.d.SetParams(Params{MaxSkips: 10, Sticky: e.params.Sticky, MaxRosterBytes: testRosterCap, MaxDrawAttempts: 64})
	s := e.session(0xaa, 0)
	o := e.order(s, 0, 1)
	e.handraises.setRoot(0xd2, 2, op7) // op1 and op3 out of the first round: it fails past rank 0
	e.dispatch(o)
	e.reject()
	if e.ledgerState(o) != inflight.StateFailed {
		t.Fatal("not failed")
	}
	e.handraises.setRoot(0xd3, 2, op1, op3, op7)
	if err := e.d.Probe(context.Background(), e.order(s, 0, 2)); err != nil {
		t.Fatalf("probe with members left = %v", err)
	}

	e2 := newEnv(t)
	e2.d.SetParams(Params{MaxSkips: 0, Sticky: e2.params.Sticky, MaxRosterBytes: testRosterCap, MaxDrawAttempts: 64})
	s2 := e2.session(0xbb, 0)
	o2 := e2.order(s2, 0, 1)
	e2.dispatch(o2)
	e2.reject()
	retry := e2.order(s2, 0, 2)
	e2.drawer.mu.Lock()
	e2.drawer.startErr = errors.New("params unreadable")
	e2.drawer.mu.Unlock()
	err := e2.d.Probe(context.Background(), retry)
	var exhausted *dispatchdraw.EpochExhaustedError
	if !errors.As(err, &exhausted) || exhausted.RetryHeight != 0 {
		t.Fatalf("probe without the next epoch's height = %v", err)
	}
	e2.drawer.mu.Lock()
	e2.drawer.startErr = nil
	e2.drawer.mu.Unlock()
	// The session moved away and back: a new binding generation restarts the rounds.
	e2.chain.update(s2, func(st *chaincli.SessionState) { st.BoundChangeHeight = testBound + 5 })
	bound := chaincli.ChainEvent{Typed: chaincli.SessionBuilderBound{SessionID: s2, NewBuilder: e2.builder, BoundChangeHeight: testBound + 5}}
	if err := e2.sessions.HandleChainEvent(bound); err != nil {
		t.Fatal(err)
	}
	e2.d.HandleChainEvent(bound)
	if err := e2.d.Probe(context.Background(), retry); err != nil {
		t.Fatalf("probe after a binding change = %v", err)
	}
}

// The walk's own failure names the same reason and next-epoch height as Probe's refusal of a
// retry, for an order that passed its last member and for one past max_skips.
func TestWalkExhaustionNamesTheRetryHeight(t *testing.T) {
	cases := []struct {
		name     string
		maxSkips uint32
		rejects  int
		want     string
	}{
		{"last member", 10, 3, "no member of the order is left after rank 3 of 3 (attempts: 0 timed out, 0 unreachable, 3 rejected)"},
		{"max skips", 0, 1, "the attempts of the sequence took 1 skips, past max_skips 0 (attempts: 0 timed out, 0 unreachable, 1 rejected)"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t)
			e.d.SetParams(Params{MaxSkips: tc.maxSkips, Sticky: e.params.Sticky, MaxRosterBytes: testRosterCap, MaxDrawAttempts: 64})
			s := e.session(0xaa, 0)
			e.dispatch(e.order(s, 0, 1))
			for range tc.rejects {
				e.reject()
			}
			failed := e.observer.snapshot().failed
			if len(failed) != 1 {
				t.Fatalf("failed = %v", failed)
			}
			var exhausted *dispatchdraw.EpochExhaustedError
			if !errors.Is(failed[0], dispatchdraw.ErrNoCapacity) || !errors.As(failed[0], &exhausted) {
				t.Fatalf("walk failure = %v", failed[0])
			}
			if exhausted.Epoch != testEpoch.Number || exhausted.RetryHeight != nextEpoch.ReferenceHeight || exhausted.Reason != tc.want {
				t.Fatalf("exhausted = %+v", exhausted)
			}
		})
	}
}

// A failed sequence sent again for another model, whose pool is another one, waits for the next
// epoch. Probe says so at once, before the input is stored, with the reason and height of the walk.
func TestProbeRefusesARetryForAnotherPool(t *testing.T) {
	other := dispatchdraw.Profile{ModelID: fill32(0x78), Version: 1}
	setup := func(t *testing.T, pool ...dispatch.RosterMember) (*env, string) {
		e := newEnv(t)
		e.drawer.others = map[dispatchdraw.Profile][]dispatch.RosterMember{other: pool}
		e.handraises.also = []*taskv1.DispatchProfileV1{{ModelId: other.ModelID[:], ProfileVersion: 1}}
		e.handraises.setRoot(0xd2, 2, op1, op3, op7)
		return e, e.session(0xaa, 0)
	}
	fail := func(e *env, s string) {
		e.dispatch(e.order(s, 0, 1))
		e.accept()
		e.refuse(s, 0)
	}
	forOther := func(o *taskv1.TaskOrderV3) { o.ModelId = other.ModelID[:] }

	t.Run("another pool", func(t *testing.T) {
		e, s := setup(t, member(op1), member(op3))
		fail(e, s)
		e.orderTerms = forOther
		retry := e.order(s, 0, 2)
		want := fmt.Sprintf("%v: epoch %d: %s; dispatchable_height=%d", dispatchdraw.ErrNoCapacity, testEpoch.Number, otherPoolReason, nextEpoch.ReferenceHeight)
		var exhausted *dispatchdraw.EpochExhaustedError
		err := e.d.Probe(context.Background(), retry)
		if !errors.As(err, &exhausted) || err.Error() != want {
			t.Fatalf("probe = %v\nwant    %s", err, want)
		}

		// The walk refuses the same order in the same words, and once it has, Probe still does: the
		// stored order is of the other model by then, its rounds are not.
		sent := len(e.streams.offers())
		e.dispatch(retry)
		e.wantNextEpoch(s, 0, sent)
		failed := e.observer.snapshot().failed
		if got := failed[len(failed)-1].Error(); got != want {
			t.Fatalf("walk = %s\nwant   %s", got, want)
		}
		if err := e.d.Probe(context.Background(), e.order(s, 0, 3)); err == nil || err.Error() != want {
			t.Fatalf("second probe = %v", err)
		}

		e.drawer.mu.Lock()
		e.drawer.epoch = nextEpoch
		e.drawer.mu.Unlock()
		if err := e.d.Probe(context.Background(), retry); err != nil {
			t.Fatalf("probe in the next epoch = %v", err)
		}
	})
	t.Run("the same model", func(t *testing.T) {
		e, s := setup(t, member(op1), member(op3))
		fail(e, s)
		if err := e.d.Probe(context.Background(), e.order(s, 0, 2)); err != nil {
			t.Fatalf("probe = %v", err)
		}
	})
	t.Run("the same members and weights", func(t *testing.T) {
		e, s := setup(t, poolMembers...)
		fail(e, s)
		e.orderTerms = forOther
		if err := e.d.Probe(context.Background(), e.order(s, 0, 2)); err != nil {
			t.Fatalf("probe = %v", err)
		}
	})
	t.Run("a pool that cannot be read", func(t *testing.T) {
		e, s := setup(t, member(op1), member(op3))
		fail(e, s)
		e.drawer.mu.Lock()
		e.drawer.poolErr = errors.New("chain unreachable")
		e.drawer.mu.Unlock()
		e.orderTerms = forOther
		if err := e.d.Probe(context.Background(), e.order(s, 0, 2)); err != nil {
			t.Fatalf("probe = %v", err)
		}
	})
	t.Run("models without a handraise", func(t *testing.T) {
		e, s := setup(t, member(op1), member(op3))
		fail(e, s)
		retry := e.order(s, 0, 2)
		for i := range 3 {
			var signed taskv1.SignedOrderV2
			if err := proto.Unmarshal(retry.SignedOrder, &signed); err != nil {
				t.Fatal(err)
			}
			model := fill32(byte(0x90 + i))
			signed.Order.ModelId = model[:]
			raw, err := proto.Marshal(&signed)
			if err != nil {
				t.Fatal(err)
			}
			retry.SignedOrder = raw
			err = e.d.Probe(context.Background(), retry)
			if !errors.Is(err, dispatchdraw.ErrNoCapacity) || !strings.Contains(err.Error(), "no admitted handraise") {
				t.Fatalf("probe = %v", err)
			}
		}
		e.drawer.mu.Lock()
		defer e.drawer.mu.Unlock()
		if e.drawer.poolReads != 0 {
			t.Fatalf("%d pools were read for models no node serves", e.drawer.poolReads)
		}
	})
	t.Run("a sequence never sent", func(t *testing.T) {
		e, s := setup(t, member(op1), member(op3))
		e.orderTerms = forOther
		if err := e.d.Probe(context.Background(), e.order(s, 0, 1)); err != nil {
			t.Fatalf("probe = %v", err)
		}
	})
}
