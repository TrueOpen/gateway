package dispatcher

import (
	"bytes"
	"context"
	"errors"
	"io"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/TrueOpen/wire/dispatch"
	"google.golang.org/protobuf/proto"

	nexusv1 "github.com/TrueOpen/nexus/gen/trueopen/nexus/v1"
	sharedv1 "github.com/TrueOpen/nexus/gen/trueopen/shared/v1"
	taskv1 "github.com/TrueOpen/nexus/gen/trueopen/task/v1"
	"github.com/TrueOpen/nexus/internal/config"
	"github.com/TrueOpen/nexus/internal/dispatchdraw"
	"github.com/TrueOpen/nexus/internal/dispatchstream"
	"github.com/TrueOpen/nexus/internal/opsmetrics"
	"github.com/TrueOpen/nexus/internal/types"
)

const chatTask = sharedv1.TaskType_TASK_TYPE_CHAT

// attestEnv is a metered env under rows, whose streams of the declared operators declared input
// attestation, with an RTT of 40 ms and the ordinary window of RTT + 500 ms.
func attestEnv(t *testing.T, rows []dispatch.InputAttestationRow, declared ...string) *env {
	t.Helper()
	e := newEnv(t)
	e.metrics = opsmetrics.New()
	e.params.InputAttestation = rows
	e.open(e.store)
	cfg := &e.d.cfg.Dispatch
	cfg.AcceptTimeoutMarginMs, cfg.AttestedAnswerMarginMs, cfg.AttestedAcceptTailMs = 500, 700, 200
	cfg.OfferInputMaxBytes = config.DefaultOfferInputMaxBytes
	e.streams.attests = map[string]bool{}
	for _, op := range []string{op1, op3, op7} {
		e.streams.rtt[op] = 40 * time.Millisecond
	}
	for _, op := range declared {
		e.streams.attests[op] = true
	}
	return e
}

// attestOrder is an inlineOrder of a client that declared input attestation.
func attestOrder(t *testing.T, e *env, sessionID string, seq uint64, version byte, taskType sharedv1.TaskType, payload []byte) types.Order {
	t.Helper()
	o := inlineOrder(t, e, sessionID, seq, version, taskType, payload)
	o.ReadsInputAttestation = true
	return o
}

func optionalFrom(height uint64) []dispatch.InputAttestationRow {
	return []dispatch.InputAttestationRow{{EffectiveHeight: height, Mode: dispatch.InputAttestationOptional}}
}

func (e *env) windowMs(ticket *taskv1.DispatchTicketV1) (answer, accept int64) {
	now := e.clock.Now().UnixMilli()
	if ticket.GetAnswerByMs() != 0 {
		answer = int64(ticket.GetAnswerByMs()) - now
	}
	return answer, int64(ticket.GetAcceptDeadlineMs()) - now
}

// The ticket asks for input attestation, with its own window, only under a row that is on, on a
// stream that declared it and for an input this Builder serves before the accept. In every other case
// neither field is set and the window is the ordinary one.
func TestAttestedTicketConditions(t *testing.T) {
	for name, c := range map[string]struct {
		rows     []dispatch.InputAttestationRow
		declared bool
		edit     func(*env)
		label    string // in CounterTicketAttestation; "" under no row
	}{
		"on":                   {rows: optionalFrom(testESH), declared: true, label: "asked"},
		"no rows":              {declared: true},
		"row not reached":      {rows: optionalFrom(testESH + 1), declared: true},
		"row turned off again": {rows: append(optionalFrom(1), dispatch.InputAttestationRow{EffectiveHeight: testESH}), declared: true},
		"undeclared":           {rows: optionalFrom(1), label: "worker_undeclared"},
		"no offer-stage reads": {rows: optionalFrom(1), declared: true, edit: func(e *env) { e.d.cfg.Dispatch.OfferInputMaxBytes = 0 }, label: "input_bound"},
		"input above the read": {rows: optionalFrom(1), declared: true, edit: func(e *env) { e.d.cfg.Dispatch.OfferInputMaxBytes = 4 }, label: "input_bound"},
	} {
		t.Run(name, func(t *testing.T) {
			var declared []string
			if c.declared {
				declared = []string{op7}
			}
			e := attestEnv(t, c.rows, declared...)
			if c.edit != nil {
				c.edit(e)
			}
			e.dispatch(attestOrder(t, e, e.session(0xaa, 0), 0, 1, chatTask, []byte("hello world")))
			_, ticket, _ := e.lastOffer()
			answer, accept := e.windowMs(ticket)
			want := map[string]uint64{c.label: 1}
			if c.label == "" {
				want = nil
			}
			if got := e.metrics.Snapshot().Counters[opsmetrics.CounterTicketAttestation]; !maps.Equal(got, want) {
				t.Fatalf("ticket_attestation %v, want %v", got, want)
			}
			if c.label == "asked" {
				if ticket.GetIssueHeight() != e.sessions.Head() || answer != 740 || accept != 940 {
					t.Fatalf("issue_height %d, answer %d ms, accept %d ms", ticket.GetIssueHeight(), answer, accept)
				}
				return
			}
			if ticket.GetIssueHeight() != 0 || ticket.GetAnswerByMs() != 0 || accept != 540 {
				t.Fatalf("issue_height %d, answer_by_ms %d, accept %d ms, want an ordinary ticket", ticket.GetIssueHeight(), ticket.GetAnswerByMs(), accept)
			}
		})
	}
}

// A ticket whose input cannot be opened does not ask for it.
func TestAttestedTicketNeedsTheInput(t *testing.T) {
	e := attestEnv(t, optionalFrom(1), op7)
	o := attestOrder(t, e, e.session(0xaa, 0), 0, 1, chatTask, []byte("hello world"))
	delete(e.inputs.data, o.TaskHash)
	e.dispatch(o)
	if _, ticket, _ := e.lastOffer(); ticket.GetIssueHeight() != 0 || ticket.GetAnswerByMs() != 0 {
		t.Fatal("the ticket asks for the attestation of an input this Builder cannot serve")
	}
	if n := e.metrics.Snapshot().Counters[opsmetrics.CounterTicketAttestation]["input_unavailable"]; n != 1 {
		t.Fatalf("input_unavailable counted %d times", n)
	}
}

// preparedOnly is an input store whose inputs are prepared but not marked READY yet.
type preparedOnly struct{ base fakeInputs }

func (preparedOnly) OpenInput(context.Context, string, string, string) (io.ReadCloser, uint64, error) {
	return nil, 0, errors.New("input not ready")
}

func (p preparedOnly) OpenPreparedInput(ctx context.Context, sessionID, taskID, taskHash string, _ []byte) (io.ReadCloser, uint64, error) {
	return p.base.OpenInput(ctx, sessionID, taskID, taskHash)
}

// A fast walk offers the order before its input is marked READY: the ticket still asks for
// attestation, and the read is served from the prepared bytes.
func TestAttestedTicketOfAPreparedInput(t *testing.T) {
	e := attestEnv(t, optionalFrom(1), op7)
	e.d.cfg.Inputs = preparedOnly{base: e.inputs}
	e.dispatch(attestOrder(t, e, e.session(0xaa, 0), 0, 1, chatTask, []byte("hello world")))
	_, ticket, hash := e.lastOffer()
	if ticket.GetIssueHeight() == 0 {
		t.Fatal("the ticket does not ask for attestation")
	}
	if err := e.offerRead(ticket, hash, ""); err != nil || len(e.streams.inputResponses()) == 0 {
		t.Fatalf("offer-stage read = %v, %d chunks", err, len(e.streams.inputResponses()))
	}
}

// The Worker of an attested text ticket reads the input before it answers. Its accept counts until
// the accept deadline, after answer_by_ms too, and the record carries the bytes it signed.
func TestAttestedTextOrderIsReadAndAccepted(t *testing.T) {
	e := attestEnv(t, optionalFrom(1), op7)
	e.dispatch(attestOrder(t, e, e.session(0xaa, 0), 0, 1, chatTask, []byte("hello world")))
	_, ticket, hash := e.lastOffer()
	if err := e.offerRead(ticket, hash, ""); err != nil {
		t.Fatalf("offer-stage read of a text order = %v", err)
	}
	var got []byte
	for _, c := range e.streams.inputResponses() {
		got = append(got, c.GetInput()...)
	}
	if string(got) != "hello world" {
		t.Fatalf("input = %q", got)
	}
	e.clock.advance(800 * time.Millisecond) // past answer_by_ms, before the accept deadline
	m, from := e.acceptHeld(ticket, hash)
	if err := e.d.HandleDispatchAccept(context.Background(), from, m); err != nil {
		t.Fatalf("accept = %v", err)
	}
	if !e.onlyBundle().Entry.GetAccept().GetInputHeld() {
		t.Fatal("the recorded accept lost input_held")
	}
}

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

// Text orders whose ticket does not ask for attestation keep refusing the offer-stage read, and their
// accept may not carry input_held; the ticket stays out for a valid answer.
func TestOrdinaryTicketTakesNoInputHeld(t *testing.T) {
	e := attestEnv(t, nil, op7)
	e.dispatch(attestOrder(t, e, e.session(0xaa, 0), 0, 1, chatTask, []byte("hello world")))
	_, ticket, hash := e.lastOffer()
	if err := e.offerRead(ticket, hash, ""); !errors.Is(err, ErrInputRefused) {
		t.Fatalf("offer-stage read of an ordinary text ticket = %v", err)
	}
	m, from := e.acceptHeld(ticket, hash)
	if err := e.d.HandleDispatchAccept(context.Background(), from, m); !errors.Is(err, ErrAnswerInvalid) {
		t.Fatalf("accept with input_held = %v", err)
	}
	e.accept()
}

// The notice that the input is missing leaves the ticket out; it counts only for the ticket out to
// its sender.
func TestInputPendingLeavesTheTicketOut(t *testing.T) {
	e := attestEnv(t, optionalFrom(1), op7)
	e.dispatch(attestOrder(t, e, e.session(0xaa, 0), 0, 1, chatTask, []byte("hello world")))
	operator, ticket, hash := e.lastOffer()
	m := &nexusv1.DispatchInputPendingV1{TaskId: ticket.GetTaskId(), DispatchTicketHash: hash[:]}
	if err := e.d.HandleDispatchInputPending(context.Background(), op1, m); !errors.Is(err, ErrAnswerInvalid) {
		t.Fatalf("notice of another Worker = %v", err)
	}
	other := proto.Clone(m).(*nexusv1.DispatchInputPendingV1)
	other.DispatchTicketHash = bytes.Repeat([]byte{1}, 32)
	if err := e.d.HandleDispatchInputPending(context.Background(), operator, other); !errors.Is(err, ErrUnknownTicket) {
		t.Fatalf("notice of an unknown ticket = %v", err)
	}
	if err := e.d.HandleDispatchInputPending(context.Background(), operator, m); err != nil {
		t.Fatalf("notice = %v", err)
	}
	if n := len(e.streams.offers()); n != 1 {
		t.Fatalf("%d offers after the notice, want the one out", n)
	}
	e.accept()
}

// INPUT_NOT_RECEIVED belongs to rows this Builder does not dispatch under: the reject is not taken, and
// the ticket times out like an unanswered one.
func TestInputNotReceivedIsNotTaken(t *testing.T) {
	e := attestEnv(t, optionalFrom(1), op7)
	e.dispatch(attestOrder(t, e, e.session(0xaa, 0), 0, 1, chatTask, []byte("hello world")))
	_, ticket, hash := e.lastOffer()
	e.rejectReason = taskv1.DispatchRejectReasonV1_DISPATCH_REJECT_REASON_V1_INPUT_NOT_RECEIVED
	m, from := e.rejectMsg(ticket, hash)
	e.rejectReason = 0
	if err := e.d.HandleDispatchReject(context.Background(), from, m); !errors.Is(err, ErrAnswerInvalid) {
		t.Fatalf("reject = %v", err)
	}
	e.clock.advance(940 * time.Millisecond)
	if ops := operatorsOf(e.streams.offers()); len(ops) != 2 || ops[1] != op1 {
		t.Fatalf("offers to %v, want the next member after the timeout", ops)
	}
	e.accept()
	if a := e.onlyBundle().Entry.GetRecord().GetRounds()[0].GetAttempts()[0]; a.GetOutcome() != outcomeTimeout || a.GetTimeoutTierOrZero() != 940 {
		t.Fatalf("first attempt %v", a)
	}
}

// An INVALID_TICKET of a text order is an ordinary reject although its input was read: text orders
// have no offer-stage input rules, and two of them do not fail the order.
func TestTextReadIsNoInputRefusal(t *testing.T) {
	e := attestEnv(t, optionalFrom(1), op1, op3, op7)
	e.d.cfg.Dispatch.InputRefusalLimit = 2
	e.dispatch(attestOrder(t, e, e.session(0xaa, 0), 0, 1, chatTask, []byte("hello world")))
	for range 2 {
		_, ticket, hash := e.lastOffer()
		if err := e.offerRead(ticket, hash, ""); err != nil {
			t.Fatal(err)
		}
		e.rejectInvalid()
	}
	if op, _ := e.accept(); op != op3 {
		t.Fatalf("winner %s, want the third member", op)
	}
}

// A Worker that read the input of a ticket that then timed out is told so when it accepts late, as
// one that was sent it inline.
func TestLateAttestedAcceptIsRevoked(t *testing.T) {
	for _, read := range []bool{true, false} {
		e := attestEnv(t, optionalFrom(1), op7)
		e.dispatch(attestOrder(t, e, e.session(0xaa, 0), 0, 1, chatTask, []byte("hello world")))
		_, ticket, hash := e.lastOffer()
		if read {
			if err := e.offerRead(ticket, hash, ""); err != nil {
				t.Fatal(err)
			}
		}
		e.clock.advance(940 * time.Millisecond)
		m, from := e.acceptHeld(ticket, hash)
		if err := e.d.HandleDispatchAccept(context.Background(), from, m); !errors.Is(err, ErrTicketClosed) {
			t.Fatalf("late accept = %v", err)
		}
		if n := len(e.streams.revokes()); (n == 1) != read {
			t.Fatalf("input read %v: %d revokes", read, n)
		}
	}
}

// A row above what this Builder supports stops its orders, before they are acknowledged and in the
// walk, without a ticket; an order below the row's height goes on.
func TestUnsupportedAttestationRowIsNotDispatched(t *testing.T) {
	for name, row := range map[string]dispatch.InputAttestationRow{
		"required":      {EffectiveHeight: testESH, Mode: dispatch.InputAttestationRequired},
		"unknown mode":  {EffectiveHeight: testESH, Mode: 3},
		"skips bounded": {EffectiveHeight: testESH, Mode: dispatch.InputAttestationOptional, MaxUnwitnessedSkips: 1},
	} {
		t.Run(name, func(t *testing.T) {
			e := attestEnv(t, []dispatch.InputAttestationRow{row}, op1, op3, op7)
			o := attestOrder(t, e, e.session(0xaa, 0), 0, 1, chatTask, []byte("hello world"))
			if err := e.d.Probe(context.Background(), o); !errors.Is(err, ErrInputAttestationUnsupported) || !errors.Is(err, dispatchdraw.ErrNoCapacity) {
				t.Fatalf("probe = %v", err)
			}
			e.dispatch(o)
			failed := e.observer.snapshot().failed
			if len(e.streams.offers()) != 0 || len(failed) != 1 || !errors.Is(failed[0], ErrInputAttestationUnsupported) {
				t.Fatalf("%d offers, failures %v", len(e.streams.offers()), failed)
			}
		})
	}
	e := attestEnv(t, []dispatch.InputAttestationRow{{EffectiveHeight: testESH + 1, Mode: dispatch.InputAttestationRequired}}, op7)
	o := attestOrder(t, e, e.session(0xaa, 0), 0, 1, chatTask, []byte("hello world"))
	if err := e.d.Probe(context.Background(), o); errors.Is(err, ErrInputAttestationUnsupported) {
		t.Fatalf("probe below the row = %v", err)
	}
	e.dispatch(o)
	e.accept()
}

func TestParamsFromChainReadsTheAttestationSchedule(t *testing.T) {
	p, err := ParamsFromChain(&taskv1.DispatchParamsV1{MaxDispatchRosterBytes: 1, InputAttestationSchedule: []*taskv1.InputAttestationRowV1{
		{EffectiveHeight: 5, Mode: 1}, {EffectiveHeight: 9, Mode: 2, MaxUnwitnessedSkips: 3, AttestedRecordLagBlocks: 4, DispatchWalkMaxBlocks: 6}}},
		&taskv1.CandidateWeightParamsV1{MaxWeightedDrawAttemptsPerSelection: 1})
	want := []dispatch.InputAttestationRow{{EffectiveHeight: 5, Mode: 1},
		{EffectiveHeight: 9, Mode: 2, MaxUnwitnessedSkips: 3, AttestedRecordLagBlocks: 4, DispatchWalkMaxBlocks: 6}}
	if err != nil || len(p.InputAttestation) != 2 || p.InputAttestation[0] != want[0] || p.InputAttestation[1] != want[1] {
		t.Fatalf("rows %v, %v", p.InputAttestation, err)
	}
}

// A published row is reported once: an error when this Builder does not support it, a warning when its
// configuration never asks for the attestation, nothing when it does.
func TestPublishedAttestationRowsAreReported(t *testing.T) {
	required := []dispatch.InputAttestationRow{{EffectiveHeight: 9, Mode: dispatch.InputAttestationRequired}}
	for name, tc := range map[string]struct {
		rows     []dispatch.InputAttestationRow
		maxBytes uint64
		alert    string
	}{
		"used":            {rows: optionalFrom(9), maxBytes: 1 << 20},
		"no offer read":   {rows: optionalFrom(9), alert: "alert=input_attestation_not_used"},
		"unsupported row": {rows: required, maxBytes: 1 << 20, alert: "alert=input_attestation_unsupported"},
		"off":             {rows: []dispatch.InputAttestationRow{{EffectiveHeight: 9}}},
	} {
		t.Run(name, func(t *testing.T) {
			e, logs := newLoggedEnv(t)
			e.d.cfg.Dispatch.AttestedAnswerMarginMs, e.d.cfg.Dispatch.AttestedAcceptTailMs = 700, 200
			e.d.cfg.Dispatch.OfferInputMaxBytes = tc.maxBytes
			p := *e.d.params.Load()
			p.InputAttestation = tc.rows
			logs.Reset()
			e.d.SetParams(p)
			e.d.SetParams(p)
			want := 1
			if tc.alert == "" {
				want = 0
			}
			if got := strings.Count(logs.String(), "alert=input_attestation"); got != want || !strings.Contains(logs.String(), tc.alert) {
				t.Fatalf("%d reports, want %d with %q:\n%s", got, want, tc.alert, logs)
			}
		})
	}
}

// The ticket of a client that did not declare input attestation is an ordinary one. The
// declaration is stored with the order, so its later tickets follow it after a restart too.
func TestAttestedTicketNeedsTheClientsDeclaration(t *testing.T) {
	for name, declared := range map[string]bool{"declared": true, "undeclared": false} {
		t.Run(name, func(t *testing.T) {
			e := attestEnv(t, optionalFrom(1), op7)
			o := attestOrder(t, e, e.session(0xaa, 0), 0, 1, chatTask, []byte("hello world"))
			o.ReadsInputAttestation = declared
			e.dispatch(o)
			_, ticket, _ := e.lastOffer()
			if on := ticket.GetIssueHeight() != 0 && ticket.GetAnswerByMs() != 0; on != declared {
				t.Fatalf("ticket asks for attestation: %t, client declared: %t", on, declared)
			}
			if n := e.metrics.Snapshot().Counters[opsmetrics.CounterTicketAttestation]["client_undeclared"]; n != 0 && declared || n != 1 && !declared {
				t.Fatalf("client_undeclared counted %d times", n)
			}
			states, err := loadStates(e.store)
			if err != nil || len(states) != 1 || states[0].ClientAttests != declared {
				t.Fatalf("stored states %d, err %v: the client's declaration was not kept with the order", len(states), err)
			}
		})
	}
}
