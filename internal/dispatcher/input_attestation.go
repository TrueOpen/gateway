package dispatcher

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/TrueOpen/wire/dispatch"

	nexusv1 "github.com/TrueOpen/nexus/gen/trueopen/nexus/v1"
	taskv1 "github.com/TrueOpen/nexus/gen/trueopen/task/v1"
	"github.com/TrueOpen/nexus/internal/dispatchdraw"
	"github.com/TrueOpen/nexus/internal/dispatchstream"
	"github.com/TrueOpen/nexus/internal/opsmetrics"
)

// ErrInputAttestationUnsupported fails an order whose row of input_attestation_schedule asks for more
// than this Builder implements: no ticket is issued for it. Nothing reaches the chain and nothing is
// charged. It comes wrapped in dispatchdraw.ErrNoCapacity.
var ErrInputAttestationUnsupported = errors.New("this Builder does not support the order's input attestation rule")

// AttestingStreams is the part of the stream hub that knows which Cortex declared input attestation
// (dispatchstream.Hub implements it). A Streams without it never gets a ticket that asks for it.
type AttestingStreams interface {
	AttestsInput(operator string) bool
}

var _ AttestingStreams = (*dispatchstream.Hub)(nil)

// attestationRows is input_attestation_schedule as wire reads it.
func attestationRows(p *taskv1.DispatchParamsV1) []dispatch.InputAttestationRow {
	var rows []dispatch.InputAttestationRow
	for _, r := range p.GetInputAttestationSchedule() {
		rows = append(rows, dispatch.InputAttestationRow{
			EffectiveHeight: r.GetEffectiveHeight(), Mode: r.GetMode(), MaxUnwitnessedSkips: r.GetMaxUnwitnessedSkips(),
			AttestedRecordLagBlocks: r.GetAttestedRecordLagBlocks(), DispatchWalkMaxBlocks: r.GetDispatchWalkMaxBlocks(),
		})
	}
	return rows
}

// attestationRow is the schedule row of an order: of the chain's current list, by the two heights the
// order and its session's binding commit, as the chain and the Workers derive it.
func (d *Dispatcher) attestationRow(order *taskv1.TaskOrderV3, boundChangeHeight uint64) dispatch.InputAttestationRow {
	return dispatch.InputAttestationRowAt(d.params.Load().InputAttestation,
		dispatch.InputAttestationRuleHeight(order.GetEarliestSubmitHeight(), boundChangeHeight))
}

// checkAttestationRow refuses a row above what this Builder implements: attestation the Worker may
// leave out, with no bound on its skips. Such an order is not dispatched under the weaker rule.
func checkAttestationRow(row dispatch.InputAttestationRow) error {
	if row.Mode > dispatch.InputAttestationOptional || row.MaxUnwitnessedSkips != 0 {
		return fmt.Errorf("%w: %w (mode %d, max_unwitnessed_skips %d, from height %d)", dispatchdraw.ErrNoCapacity,
			ErrInputAttestationUnsupported, row.Mode, row.MaxUnwitnessedSkips, row.EffectiveHeight)
	}
	return nil
}

// attestedWindow is the times of a ticket that asks its Worker to attest the input: the answer is
// due answerMs after the issue and the ticket stays open acceptMs. Both are zero for any other ticket;
// skip then says why, when the order's schedule row would have allowed it.
type attestedWindow struct {
	answerMs, acceptMs uint64
	skip               string
}

func (w attestedWindow) on() bool { return w.acceptMs != 0 }

// outcome is the label of a ticket in opsmetrics.CounterTicketAttestation, "" under no row.
func (w attestedWindow) outcome() string {
	if w.on() {
		return "asked"
	}
	return w.skip
}

// attestedWindow decides whether the ticket of operator asks for input attestation. It does only
// under a schedule row that is on, for a client and on a stream whose Cortex both declared it, and for
// an input this Builder can serve before the accept: the client checks the ticket and the accept that
// come with its output, and one that does not know the fields refuses the output. Otherwise the ticket
// and its window are what they were before the fields. Caller holds o.mu.
func (d *Dispatcher) attestedWindow(ctx context.Context, o *order, operator string, rttMs uint64, measured bool) attestedWindow {
	order := o.signed.GetOrder()
	if d.attestationRow(order, o.st.BoundChangeHeight).Mode != dispatch.InputAttestationOptional {
		return attestedWindow{}
	}
	if !o.st.ClientAttests {
		return attestedWindow{skip: "client_undeclared"}
	}
	if hub, ok := d.cfg.Streams.(AttestingStreams); !ok || !hub.AttestsInput(operator) {
		return attestedWindow{skip: "worker_undeclared"}
	}
	size := order.GetInputSizeBytes()
	answerMs, acceptMs, ok := d.cfg.Dispatch.AttestedWindowMs(rttMs, measured, size)
	if !ok {
		return attestedWindow{skip: "input_bound"}
	}
	if d.cfg.Inputs == nil || d.cfg.Sessions.Head() == 0 {
		return attestedWindow{skip: "not_ready"}
	}
	rc, stored, err := d.openInput(ctx, o.st.SessionID, o.st.TaskID, o.st.TaskHash, order.GetInputHash())
	if err == nil {
		_ = rc.Close()
		if stored != size {
			err = fmt.Errorf("%d bytes stored, the order names %d", stored, size)
		}
	}
	if err != nil {
		d.log.Warn("ticket without input attestation: the input cannot be served", "session_id", o.st.SessionID,
			"order_sequence", o.st.Sequence, "err", err)
		return attestedWindow{skip: "input_unavailable"}
	}
	return attestedWindow{answerMs: answerMs, acceptMs: acceptMs}
}

// openInput opens the stored input of an order version. OpenTask hands the order over before it marks
// the input READY, so an early read can run ahead of the INPUT index; the prepared bytes, on disk
// under the order's full key and named by inputHash, are opened then.
func (d *Dispatcher) openInput(ctx context.Context, sessionID, taskID, taskHash string, inputHash []byte) (io.ReadCloser, uint64, error) {
	rc, size, err := d.cfg.Inputs.OpenInput(ctx, sessionID, taskID, taskHash)
	if err == nil {
		return rc, size, nil
	}
	if prepared, ok := d.cfg.Inputs.(PreparedInputs); ok {
		if prc, psize, perr := prepared.OpenPreparedInput(ctx, sessionID, taskID, taskHash, inputHash); perr == nil {
			return prc, psize, nil
		}
	}
	return nil, 0, err
}

// checkInputHeld refuses an accept that attests the input of a ticket that did not ask for it: the
// chain takes no record with one.
func checkInputHeld(ticket *taskv1.DispatchTicketV1, m *taskv1.DispatchAcceptV1) error {
	if m.GetInputHeld() && ticket.GetIssueHeight() == 0 {
		return fmt.Errorf("%w: input_held for ticket %x without issue_height", ErrAnswerInvalid, m.GetDispatchTicketHash())
	}
	return nil
}

// HandleDispatchInputPending notes that the input of the ticket out has not reached its Worker. It
// answers nothing and is not recorded: the ticket stays out until its accept deadline.
func (d *Dispatcher) HandleDispatchInputPending(_ context.Context, operator string, m *nexusv1.DispatchInputPendingV1) error {
	d.mu.Lock()
	o := d.tickets[string(m.GetDispatchTicketHash())]
	d.mu.Unlock()
	if o == nil {
		return fmt.Errorf("%w: input pending for ticket %x", ErrUnknownTicket, m.GetDispatchTicketHash())
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	a := o.st.pending()
	if a == nil || !bytes.Equal(a.Hash, m.GetDispatchTicketHash()) || a.Operator != operator || !a.Attested ||
		!bytes.Equal(mustHex(o.st.TaskID), m.GetTaskId()) {
		return fmt.Errorf("%w: input pending does not name the ticket out to this Worker", ErrAnswerInvalid)
	}
	d.cfg.Metrics.Inc(opsmetrics.CounterInputPending, "reported")
	d.log.Info("dispatch input pending at the Worker", append([]any{"session_id", o.st.SessionID, "order_sequence", o.st.Sequence,
		"operator", operator, "input_reads", a.InputReads}, d.answerTiming(o, a, true)...)...)
	return nil
}

// probeAttestationRow refuses a new order under a row this Builder does not support before it is
// acknowledged. A session that cannot be read is left to the walk.
func (d *Dispatcher) probeAttestationRow(ctx context.Context, sessionID string, order *taskv1.TaskOrderV3) error {
	if len(d.params.Load().InputAttestation) == 0 {
		return nil
	}
	session, _, err := d.cfg.Sessions.Lookup(ctx, sessionID)
	if err != nil || !session.Found {
		return nil
	}
	return checkAttestationRow(d.attestationRow(order, session.BoundChangeHeight))
}

// warnAttestationRows reports every row of p that before did not have and that this Builder does not
// support, or whose attestation its configuration never asks for: rows are published ahead of their
// height, so an operator can upgrade or configure before they apply.
func (d *Dispatcher) warnAttestationRows(before, p *Params) {
	known := map[dispatch.InputAttestationRow]bool{}
	if before != nil {
		for _, row := range before.InputAttestation {
			known[row] = true
		}
	}
	for _, row := range p.InputAttestation {
		if known[row] || row.Mode == dispatch.InputAttestationOff && row.MaxUnwitnessedSkips == 0 {
			continue
		}
		if err := checkAttestationRow(row); err != nil {
			d.log.Error("the chain published an input attestation rule this Builder does not support; its orders will be refused",
				"alert", "input_attestation_unsupported", "from_height", row.EffectiveHeight, "err", err)
		} else if _, _, ok := d.cfg.Dispatch.AttestedWindowMs(0, true, 1); !ok {
			d.log.Warn("this Builder's configuration never asks for the input attestation the chain allows; set offer_input_max_bytes, attested_answer_margin_ms and attested_accept_tail_ms",
				"alert", "input_attestation_not_used", "from_height", row.EffectiveHeight)
		}
	}
}
