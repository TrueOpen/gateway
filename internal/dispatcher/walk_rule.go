package dispatcher

import (
	"context"
	"errors"
	"fmt"

	taskv1 "github.com/TrueOpen/nexus/gen/trueopen/task/v1"
	"github.com/TrueOpen/nexus/internal/dispatchdraw"
	"github.com/TrueOpen/nexus/internal/inflight"
	"github.com/TrueOpen/nexus/internal/types"
)

// Walk rules of a dispatch record (DispatchRecordV1.walk_rule).
const (
	walkRuleContinues uint32 = 1
	walkRuleFromStart uint32 = 2
)

// walkFromStart reports whether every round of an order starts at rank 0 and passes over the
// members already asked, instead of going on after the last rank of the round before it. It goes by
// the signed earliest_submit_height and the chain's current full_walk_height, as the chain does: the
// chain fixes the height long before it is reached, so both read the same one.
func (d *Dispatcher) walkFromStart(o *taskv1.TaskOrderV3) bool {
	h := d.params.Load().FullWalkHeight
	return h != 0 && o.GetEarliestSubmitHeight() >= h
}

// earlierWalkRefused refuses a retry signed for a height below full_walk_height after rounds of the
// same epoch and binding generation that started at rank 0. A record states one rule for all of its
// rounds, and those may ask a lower rank after a higher one. The answer names the height from which
// a re-signed retry goes on. A state that cannot be read leaves the retry unavailable. nil in every
// other case: another epoch or binding generation starts the rounds afresh.
func (d *Dispatcher) earlierWalkRefused(ctx context.Context, o types.Order, order *taskv1.TaskOrderV3) error {
	prev := d.get(stateKey(o.SessionID, o.OrderSequence))
	if prev == nil || d.walkFromStart(order) {
		return nil
	}
	prev.mu.Lock()
	st := prev.st
	later := st.Phase == phaseFailed && st.WalkFromStart && len(st.Rounds) > 0 && st.Epoch != nil
	var number uint64
	if later {
		number = st.Epoch.Number
	}
	binding, stored := roundsBinding(st)
	bound := st.BoundChangeHeight
	prev.mu.Unlock()
	if !later {
		return nil
	}
	epoch, err := d.cfg.Drawer.EpochOf(ctx, order.GetEarliestSubmitHeight())
	switch {
	case errors.Is(err, dispatchdraw.ErrDispatchNotReady):
		return err
	case err != nil:
		return fmt.Errorf("%w: epoch of the order: %v", inflight.ErrUnavailable, err)
	case epoch.Number != number:
		return nil
	}
	session, _, err := d.cfg.Sessions.Lookup(ctx, o.SessionID)
	if err != nil || !session.Found {
		return fmt.Errorf("%w: session of the order not read: %v", inflight.ErrUnavailable, err)
	}
	if session.BoundBuilder != d.cfg.Builder || stored && max(bound, session.BoundChangeHeight) != binding {
		return nil
	}
	return &dispatchdraw.EpochExhaustedError{Epoch: epoch.Number, RetryHeight: d.params.Load().FullWalkHeight,
		Reason: "the earlier attempts of the sequence were signed for a later walk rule"}
}

// walkRule is the rule a record states. The earlier rule is stated only when the operator asks for
// it: a chain that does not know the field refuses a record that carries it.
func walkRule(st *orderState, stateRule bool) uint32 {
	switch {
	case st.WalkFromStart:
		return walkRuleFromStart
	case stateRule:
		return walkRuleContinues
	default:
		return 0
	}
}
