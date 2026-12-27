package dispatcher

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"

	"github.com/TrueOpen/wire/dispatch"

	taskv1 "github.com/TrueOpen/nexus/gen/trueopen/task/v1"
	"github.com/TrueOpen/nexus/internal/chaincli"
	"github.com/TrueOpen/nexus/internal/dispatchdraw"
)

// refuse fails the orders of the session from sequence from on, as a refused record of from does.
func (e *env) refuse(sessionID string, from uint64) {
	e.t.Helper()
	if err := e.ledger.Suspend(sessionID, from); err != nil {
		e.t.Fatal(err)
	}
	e.d.Suspend(context.Background(), sessionID, from, fmt.Errorf("%w: sequence %d", ErrRecordRejected, from))
}

// cancel makes the chain cancel sequence seq of the session.
func (e *env) cancel(sessionID string, seq uint64) {
	e.t.Helper()
	e.chain.update(sessionID, func(st *chaincli.SessionState) { st.NextExpectedSequence = seq + 1 })
	if err := e.sessions.HandleChainEvent(chaincli.ChainEvent{Height: testESH, Typed: chaincli.OrderCancelled{SessionID: sessionID, OrderSequence: seq}}); err != nil {
		e.t.Fatal(err)
	}
}

// wantNextEpoch checks that order (session, seq) failed naming the next epoch, with no new offer.
func (e *env) wantNextEpoch(sessionID string, seq uint64, offers int) {
	e.t.Helper()
	if n := len(e.streams.offers()); n != offers {
		e.t.Fatalf("%d offers, want %d", n, offers)
	}
	if p, _ := e.phaseOf(sessionID, seq); p != phaseFailed {
		e.t.Fatalf("order %d = %s", seq, p)
	}
	failed := e.observer.snapshot().failed
	var exhausted *dispatchdraw.EpochExhaustedError
	if len(failed) == 0 || !errors.As(failed[len(failed)-1], &exhausted) || exhausted.RetryHeight != 2*testEpochLength {
		e.t.Fatalf("failed = %v", failed)
	}
}

// Order 1 was drawn as if order 0 were recorded with its winner. Order 0 is cancelled instead, so
// the chain knows no previous winner. Where the draw puts the same Worker first anyway, order 1
// goes on, and its record no longer says sticky_applied.
func TestResendAfterACancelledOrderDropsTheStickyClaim(t *testing.T) {
	e := newEnv(t)
	s := e.session(0xaa, 0)
	e.dispatch(e.order(s, 0, 1))
	e.accept() // op7, rank 0 of the draw
	e.dispatch(e.order(s, 1, 1))
	if op, ticket, _ := e.lastOffer(); op != op7 || ticket.GetStickyRunCount() != 2 {
		t.Fatalf("order 1 offered to %s: %v", op, ticket)
	}
	e.accept()
	e.refuse(s, 0)
	e.cancel(s, 0)

	e.dispatch(e.order(s, 1, 1))
	op, ticket, _ := e.lastOffer()
	if op != op1 || ticket.GetDispatchRound() != 1 || ticket.GetRank() != 1 || ticket.GetStickyAnchorSequence() != 1 || ticket.GetStickyRunCount() != 1 {
		t.Fatalf("resent order 1 offered to %s: %v", op, ticket)
	}
	e.accept()
	bundles := e.recorder.recorded()
	if rec := checkRecordable(t, e, bundles[len(bundles)-1], testBound); rec.GetStickyApplied() {
		t.Fatal("the record claims the winner of a cancelled order")
	}
}

// Order 0 was won by a Worker the draw does not put first, and order 1 asked it first. Once order
// 0 is cancelled no record of order 1 with that attempt follows the draw, so order 1 waits for the
// next epoch, where it is drawn afresh.
func TestResendAfterACancelledOrderWaitsForTheNextEpoch(t *testing.T) {
	e := newEnv(t)
	s := e.session(0xaa, 0)
	e.dispatch(e.order(s, 0, 1))
	e.reject() // op7
	e.accept() // op1
	e.dispatch(e.order(s, 1, 1))
	if op, ticket, _ := e.lastOffer(); op != op1 || ticket.GetRank() != 0 {
		t.Fatalf("order 1 offered to %s: %v", op, ticket)
	}
	e.refuse(s, 0)
	e.cancel(s, 0)
	sent := len(e.streams.offers())
	e.dispatch(e.order(s, 1, 1))
	e.wantNextEpoch(s, 1, sent)

	e.drawer.mu.Lock()
	e.drawer.epoch.Number, e.drawer.epoch.ReferenceHeight = 2, 2*testEpochLength
	e.drawer.mu.Unlock()
	e.dispatch(e.order(s, 1, 1))
	op, ticket, _ := e.lastOffer()
	if op != op7 || ticket.GetDispatchRound() != 0 || ticket.GetRank() != 0 || ticket.GetStickyRunCount() != 1 {
		t.Fatalf("order 1 in the next epoch offered to %s: %v", op, ticket)
	}
	e.accept()
	bundles := e.recorder.recorded()
	if rec := checkRecordable(t, e, bundles[len(bundles)-1], testBound); rec.GetStickyApplied() {
		t.Fatal("the record of the next epoch claims stickiness")
	}
}

// Order 0 is sent again and won by another Worker. Order 1, sent again too, waits for that winner
// and then for the next epoch: its first round asked the earlier winner first.
func TestResendAfterAnotherWinnerWaitsForTheNextEpoch(t *testing.T) {
	e := newEnv(t)
	s := e.session(0xaa, 0)
	e.dispatch(e.order(s, 0, 1))
	e.accept() // op7
	e.dispatch(e.order(s, 1, 1))
	e.accept() // op7 again
	e.refuse(s, 0)
	e.dispatch(e.order(s, 0, 1))
	sent := len(e.streams.offers())
	e.dispatch(e.order(s, 1, 1))
	if n := len(e.streams.offers()); n != sent {
		t.Fatalf("%d offers: order 1 must wait for order 0", n)
	}
	if op, _ := e.accept(); op != op1 { // order 0
		t.Fatalf("order 0 won by %s", op)
	}
	e.wantNextEpoch(s, 1, sent)
}

// The session's previous winner is on the chain and nothing of it changed: a resend goes on with
// the promotion of its first round.
func TestResendKeepsAStickyChoiceThatStillHolds(t *testing.T) {
	e := newEnv(t)
	s := e.session(0xaa, 6)
	e.chain.update(s, func(st *chaincli.SessionState) {
		st.LastRecordWinner, st.StickyAnchorSequence, st.StickyAnchorHeight, st.StickyRunCount = op3, 5, 80, 1
	})
	e.dispatch(e.order(s, 6, 1))
	e.accept() // op3, promoted
	e.refuse(s, 6)
	// The promoted Worker is busy now. Stickiness stays decided by the roster of round 0.
	e.handraises.setRoot(0xd2, 2, op1, op7)
	e.dispatch(e.order(s, 6, 1))
	if op, ticket, _ := e.lastOffer(); op != op7 || ticket.GetRank() != 1 || ticket.GetDispatchRound() != 1 {
		t.Fatalf("resent order offered to %s: %v", op, ticket)
	}
	e.accept()
	bundles := e.recorder.recorded()
	if rec := checkRecordable(t, e, bundles[len(bundles)-1], testBound); !rec.GetStickyApplied() {
		t.Fatal("the record lost the promotion of its first round")
	}
}

// A restart between the resend and its next round does not lose the check.
func TestResendCheckSurvivesARestart(t *testing.T) {
	e := newEnv(t)
	s := e.session(0xaa, 0)
	e.dispatch(e.order(s, 0, 1))
	e.reject() // op7
	e.accept() // op1
	e.dispatch(e.order(s, 1, 1))
	e.refuse(s, 0)
	e.cancel(s, 0)
	sent := len(e.streams.offers())
	e.keys.mu.Lock()
	e.keys.builderErr = fmt.Errorf("%w: balance 5 below 10", ErrCompensationBelowMin)
	e.keys.mu.Unlock()
	e.dispatch(e.order(s, 1, 1)) // parked before its round opens
	e.keys.mu.Lock()
	e.keys.builderErr = nil
	e.keys.mu.Unlock()
	e.open(e.store)
	if err := e.d.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	e.wantNextEpoch(s, 1, sent)
}

// A failed sequence may be sent again as an order for another model. Its pool is another one, so the
// ranks already asked mean nothing in its draw, and it waits for the next epoch in every mode.
func TestResendForAnotherModelWaitsForTheNextEpoch(t *testing.T) {
	other := dispatchdraw.Profile{ModelID: fill32(0x78), Version: 1}
	for name, setup := range map[string]func(*env){
		"bonded":           func(*env) {},
		"stakeless":        func(e *env) { e.drawer.epoch.StakelessAdmission = true },
		"with a switch on": func(e *env) { e.d.cfg.Dispatch.EnablePrefixAffinity = true },
	} {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t)
			setup(e)
			// op3 has the same weight in both pools; op7 does not serve the other model.
			e.drawer.others = map[dispatchdraw.Profile][]dispatch.RosterMember{other: {member(op1), member(op3)}}
			e.handraises.also = []*taskv1.DispatchProfileV1{{ModelId: other.ModelID[:], ProfileVersion: 1}}
			e.handraises.setRoot(0xd2, 2, op1, op3, op7)
			s := e.session(0xaa, 0)
			e.dispatch(e.order(s, 0, 1))
			if op, _, _ := e.lastOffer(); op != op7 {
				t.Fatalf("offered to %s", op)
			}
			e.accept()
			e.refuse(s, 0)
			sent := len(e.streams.offers())
			e.orderTerms = func(o *taskv1.TaskOrderV3) { o.ModelId = other.ModelID[:] }
			e.dispatch(e.order(s, 0, 2))
			e.wantNextEpoch(s, 0, sent)

			e.drawer.mu.Lock()
			e.drawer.epoch.Number, e.drawer.epoch.ReferenceHeight = 2, 2*testEpochLength
			e.drawer.mu.Unlock()
			e.dispatch(e.order(s, 0, 2))
			if op, ticket, _ := e.lastOffer(); op != op1 || ticket.GetRank() != 0 || ticket.GetDispatchRound() != 0 {
				t.Fatalf("in the next epoch offered to %s: %v", op, ticket)
			}
		})
	}
}

// Under stakeless admission a round's roster holds only its pass, so the chain checks a claimed
// promotion against the pool, and takes an order that claims none as drawn.
func TestResendUnderStakelessAdmission(t *testing.T) {
	for name, tc := range map[string]struct {
		applied bool
		winner  string
		fails   bool
	}{
		"claim still true": {applied: true, winner: op1},
		"claim now false":  {applied: true, winner: "", fails: true},
		"no claim":         {applied: false, winner: op3},
	} {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t)
			s := e.session(0xaa, 6)
			ep := testEpoch
			ep.StakelessAdmission = true
			draw := &dispatchdraw.Draw{Epoch: ep, Pool: dispatchdraw.NewPool(ep, testProfile, poolMembers), Drawn: e.drawer.drawn}
			sticky := &taskv1.DispatchStickySnapshotV1{}
			if tc.applied {
				w := op1
				sticky = &taskv1.DispatchStickySnapshotV1{LastRecordWinner: &w, AnchorSequence: 5, AnchorHeight: 80, RunCount: 1}
			}
			ord, err := dispatchdraw.NewOrderForPool(draw.Drawn, draw.Pool, dispatchdraw.PoolRoster(draw.Pool), sticky, e.params.Sticky, testESH, 6)
			if err != nil || ord.StickyApplied != tc.applied {
				t.Fatalf("order = %+v, %v", ord, err)
			}
			signed, err := (&orderState{SignedOrder: e.order(s, 6, 1).SignedOrder}).signedOrder()
			if err != nil {
				t.Fatal(err)
			}
			o := &order{signed: signed, draw: ord, st: &orderState{SessionID: s, Sequence: 6, Members: ord.Members, StickyApplied: ord.StickyApplied,
				Epoch: &epochState{Number: ep.Number, StakelessAdmission: true}}}
			e.chain.update(s, func(st *chaincli.SessionState) {
				st.LastRecordWinner, st.StickyAnchorSequence, st.StickyAnchorHeight, st.StickyRunCount = tc.winner, 5, 80, 1
			})
			session, _, err := e.sessions.Lookup(context.Background(), s)
			if err != nil {
				t.Fatal(err)
			}
			session.LastRecordWinner = tc.winner
			session.StickyAnchorSequence, session.StickyAnchorHeight, session.StickyRunCount = 5, 80, 1
			wait, reason := e.d.recheckSticky(context.Background(), o, session, draw)
			if wait || (reason != nil) != tc.fails {
				t.Fatalf("recheck = %v, %v", wait, reason)
			}
			if !tc.fails && (o.st.StickyApplied != tc.applied || !reflect.DeepEqual(o.draw.Members, ord.Members)) {
				t.Fatalf("order after the recheck = %+v", o.st)
			}
		})
	}
}
