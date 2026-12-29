package dispatcher

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"runtime/debug"
	"sync"

	taskv1 "github.com/TrueOpen/nexus/gen/trueopen/task/v1"
	"github.com/TrueOpen/nexus/internal/dispatchdraw"
)

// CheckOrders lists the Workers that wait for the chain's admission check.
type CheckOrders interface {
	// Waiting returns the operators that wait for a check order of the model.
	Waiting(ctx context.Context, modelID string) ([]string, error)
}

// checkDrawer is a Drawer that can draw among the waiting Workers (dispatchdraw.Drawer).
type checkDrawer interface {
	DrawCheck(ctx context.Context, sessionID [32]byte, sequence, earliestSubmitHeight uint64, profile dispatchdraw.Profile, maxAttempts uint32, waiting []string) (*dispatchdraw.Draw, error)
}

// isCheckOrder tells whether o is a check order: one of the account that pays for them. No other
// order goes to a Worker that waits for its check.
func (d *Dispatcher) isCheckOrder(o *taskv1.TaskOrderV3) bool {
	account := d.cfg.Dispatch.AdmissionCheckAccount
	return account != "" && d.cfg.CheckOrders != nil && o.GetUserAddress() == account
}

// draw draws the order's candidates.
func (d *Dispatcher) draw(ctx context.Context, o *taskv1.TaskOrderV3, sequence uint64, profile dispatchdraw.Profile, maxAttempts uint32) (*dispatchdraw.Draw, error) {
	session, esh := [32]byte(o.GetSessionId()), o.GetEarliestSubmitHeight()
	if !d.isCheckOrder(o) {
		return d.cfg.Drawer.Draw(ctx, session, sequence, esh, profile, maxAttempts)
	}
	return d.drawCheck(ctx, o, sequence, profile, maxAttempts)
}

// drawCheck draws among the Workers that wait for their check. A panic fails this order for good:
// it would otherwise end the process, and again after each restart, since the order is on disk.
func (d *Dispatcher) drawCheck(ctx context.Context, o *taskv1.TaskOrderV3, sequence uint64, profile dispatchdraw.Profile, maxAttempts uint32) (draw *dispatchdraw.Draw, err error) {
	defer func() {
		if p := recover(); p != nil {
			d.log.Error("the draw of a check order panicked; other orders go on",
				"session_id", hex.EncodeToString(o.GetSessionId()), "order_sequence", sequence, "panic", p, "stack", string(debug.Stack()))
			draw, err = nil, fmt.Errorf("%w: the draw of the check order panicked: %v", dispatchdraw.ErrNoCapacity, p)
		}
	}()
	session, esh := [32]byte(o.GetSessionId()), o.GetEarliestSubmitHeight()
	drawer, ok := d.cfg.Drawer.(checkDrawer)
	if !ok {
		return nil, errors.New("the drawer draws no check orders")
	}
	waiting, err := d.cfg.CheckOrders.Waiting(ctx, hex.EncodeToString(o.GetModelId()))
	if err != nil {
		return nil, fmt.Errorf("read the Workers that wait for their check: %w", err)
	}
	if len(waiting) == 0 {
		return nil, fmt.Errorf("%w: no Worker waits for its check", dispatchdraw.ErrNoCapacity)
	}
	return drawer.DrawCheck(ctx, session, sequence, esh, profile, maxAttempts, waiting)
}

// checkTurns gives a Worker one check order of a model at a time. The chain takes a second one
// for a check that has started, so until the first is on chain nobody else may offer another.
// The turns are those of this Builder alone, which is why one Builder sends the check orders.
type checkTurns struct {
	mu    sync.Mutex
	turns map[checkTurn]checkTurnHolder
}

type checkTurn struct{ operator, model string }

// checkTurnHolder is the order that has the turn, until the chain admits its record no more.
type checkTurnHolder struct {
	order    string
	deadline uint64
}

// take gives the order the turn unless another order has it at head.
func (t *checkTurns) take(turn checkTurn, order string, deadline, head uint64) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	for k, h := range t.turns {
		if head > h.deadline {
			delete(t.turns, k)
		}
	}
	if h, ok := t.turns[turn]; ok && h.order != order {
		return false
	}
	if t.turns == nil {
		t.turns = map[checkTurn]checkTurnHolder{}
	}
	t.turns[turn] = checkTurnHolder{order: order, deadline: deadline}
	return true
}

// release ends the turns of the order.
func (t *checkTurns) release(order string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for k, h := range t.turns {
		if h.order == order {
			delete(t.turns, k)
		}
	}
}

// takeCheckTurn reports whether a check order may be offered to operator. An order of any other
// kind always may. Caller holds o.mu.
func (d *Dispatcher) takeCheckTurn(o *order, operator string) bool {
	signed := o.signed.GetOrder()
	if !d.isCheckOrder(signed) {
		return true
	}
	d.endCheckTurn(o)
	entry, ok := d.cfg.Ledger.Get(o.st.SessionID, o.st.Sequence)
	if !ok {
		return false
	}
	return d.checks.take(checkTurn{operator: operator, model: hex.EncodeToString(signed.GetModelId())}, o.key(), d.recordDeadline(o, entry), d.cfg.Sessions.Head())
}

// endCheckTurn ends the turn of an order whose Worker owes no answer and holds no accept of it.
// Any other turn lasts until the record is on chain or can no longer be. Caller holds o.mu.
func (d *Dispatcher) endCheckTurn(o *order) {
	if o.st.checkedOperator() == "" {
		d.checks.release(o.key())
	}
}

// checkedOperator is the Worker that may still act on the last ticket of the order: it is out, or
// its accept arrived, whatever became of the order since.
func (s *orderState) checkedOperator() string {
	for i := len(s.Rounds) - 1; i >= 0; i-- {
		if n := len(s.Rounds[i].Attempts); n > 0 {
			switch a := s.Rounds[i].Attempts[n-1]; a.Outcome {
			case outcomeRejected, outcomeTimeout:
				return ""
			default:
				return a.Operator
			}
		}
	}
	return ""
}
