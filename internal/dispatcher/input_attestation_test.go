package dispatcher

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	taskv1 "github.com/TrueOpen/nexus/gen/trueopen/task/v1"
	"github.com/TrueOpen/nexus/internal/dispatchstream"
)

func (e *env) acceptHeld(ticket *taskv1.DispatchTicketV1, hash [32]byte) (*taskv1.DispatchAcceptV1, dispatchstream.Origin) {
	e.t.Helper()
	m, from := e.acceptMsg(ticket, hash)
	m.InputHeld, m.ServiceSignature = true, nil
	raw, digest, err := signMessage(cortexKey(e.t), acceptName, m, func(sig []byte) { m.ServiceSignature = sig })
	if err != nil {
		e.t.Fatal(err)
	}
	from.Raw, from.Digest = raw, digest
	return m, from
}

// The accept of a ticket without issue_height may not carry input_held; the ticket stays out for a
// valid answer.
func TestOrdinaryTicketTakesNoInputHeld(t *testing.T) {
	e := newEnv(t)
	e.dispatch(e.order(e.session(0xaa, 0), 0, 1))
	operator, ticket, hash := e.lastOffer()
	if ticket.GetIssueHeight() != 0 {
		t.Fatalf("issue_height = %d", ticket.GetIssueHeight())
	}
	m, from := e.acceptHeld(ticket, hash)
	if err := e.d.HandleDispatchAccept(context.Background(), from, m); !errors.Is(err, ErrAnswerInvalid) {
		t.Fatalf("accept with input_held = %v", err)
	}
	if winner, _ := e.accept(); winner != operator {
		t.Fatalf("winner %s, want %s", winner, operator)
	}
	if e.onlyBundle().Entry.GetAccept().GetInputHeld() {
		t.Fatal("the recorded accept has input_held")
	}
}

// INPUT_NOT_RECEIVED belongs to rows this Builder does not dispatch under: the reject is not taken, and
// the ticket times out like an unanswered one.
func TestInputNotReceivedIsNotTaken(t *testing.T) {
	e := newEnv(t)
	e.d.cfg.Dispatch.AcceptTimeoutMarginMs = 500
	e.streams.rtt[op7] = 45 * time.Millisecond
	e.dispatch(e.order(e.session(0xaa, 0), 0, 1))
	_, ticket, hash := e.lastOffer()
	e.rejectReason = taskv1.DispatchRejectReasonV1_DISPATCH_REJECT_REASON_V1_INPUT_NOT_RECEIVED
	m, from := e.rejectMsg(ticket, hash)
	e.rejectReason = 0
	if err := e.d.HandleDispatchReject(context.Background(), from, m); !errors.Is(err, ErrAnswerInvalid) {
		t.Fatalf("reject = %v", err)
	}
	if n := len(e.streams.offers()); n != 1 {
		t.Fatalf("%d offers after the reject, want the one out", n)
	}
	e.clock.advance(545 * time.Millisecond)
	if ops := operatorsOf(e.streams.offers()); len(ops) != 2 || ops[1] != op1 {
		t.Fatalf("offers to %v, want the next member after the timeout", ops)
	}
	e.accept()
	rec := checkRecordable(t, e, e.onlyBundle(), testBound)
	if got := outcomes(rec); !reflect.DeepEqual(got, []string{"0:0:TIMEOUT", "0:1:ACCEPTED"}) {
		t.Fatalf("attempts = %v", got)
	}
	if a := rec.GetRounds()[0].GetAttempts()[0]; a.GetTimeoutTierOrZero() != 545 || a.GetRejectReason() != 0 {
		t.Fatalf("first attempt %v", a)
	}
}
