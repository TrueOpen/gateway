package dispatcher

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/TrueOpen/wire/dispatch"
	"google.golang.org/protobuf/proto"

	taskv1 "github.com/TrueOpen/nexus/gen/trueopen/task/v1"
	"github.com/TrueOpen/nexus/internal/dispatchdraw"
	"github.com/TrueOpen/nexus/internal/inflight"
)

// otherPoolReason is the reason of a sequence sent again as an order that draws from another pool.
const otherPoolReason = "the order sent again draws from another pool than the first round of the sequence"

// otherPoolReadTimeout bounds how long a resent order's answer waits for its pool to be read.
const otherPoolReadTimeout = 2 * time.Second

// otherPool reports whether o, sent again on a sequence whose earlier rounds in the epoch drew
// members, is certain to fail recheckSticky's pool check. The pool is normally built already; one
// that is not is read here, since the walk needs it next anyway. Whatever is not certain (the pool
// cannot be read in time, or is empty) is left to the walk, as is a check order, which does not
// draw from the pool.
func (d *Dispatcher) otherPool(ctx context.Context, o *taskv1.TaskOrderV3, epoch dispatchdraw.Epoch, members []dispatch.RosterMember) bool {
	model := o.GetModelId()
	if len(members) == 0 || len(model) != 32 || d.isCheckOrder(o) {
		return false
	}
	ctx, cancel := context.WithTimeout(ctx, otherPoolReadTimeout)
	defer cancel()
	pool, err := d.cfg.Drawer.Pool(ctx, epoch, dispatchdraw.Profile{ModelID: [32]byte(model), Version: o.GetProfileVersion()})
	if err != nil {
		d.log.Warn("pool of a resent order not read; the walk decides whether it can go on", "epoch", epoch.Number, "err", err)
		return false
	}
	return len(pool.Members) > 0 && !samePool(pool.Members, members)
}

// recheckSticky decides stickiness again for a failed sequence that was sent again in the epoch
// and binding generation of its earlier rounds. The order was drawn with the sticky state an
// earlier order of the session was expected to leave. That order may since have been refused,
// cancelled or won by another Worker, and the chain checks the record against the state the
// session really has when it admits it.
//
// When the decision gives the same member order, the order goes on with the sticky commitments of
// the new decision. When it gives another one, the ranks already asked cannot be brought in line
// with it: a record lists every round, and ranks only grow. The order then fails until the next
// epoch, which draws it afresh.
//
// The order sent again may be another one, for another model. Its draw is then over another pool,
// and the ranks of the earlier rounds mean nothing in it: such an order waits for the next epoch
// too, in every admission mode and with every switch.
//
// It reports wait while an earlier order of the session has no winner yet. An order with one of
// the experimental preference switches on does not follow the draw alone; past the pool check it is
// left as it is.
// Caller holds o.mu.
func (d *Dispatcher) recheckSticky(ctx context.Context, o *order, session inflight.Session, draw *dispatchdraw.Draw) (wait bool, reason error) {
	st := o.st
	if !samePool(draw.Drawn, st.Members) {
		return false, d.waitForNextEpoch(ctx, st, otherPoolReason)
	}
	if d.cfg.Dispatch.EnableNonblockingSticky || d.cfg.Dispatch.EnablePrefixAffinity || d.billingDemotionActive() {
		return false, nil
	}
	if draw.Epoch.StakelessAdmission && !st.StickyApplied {
		// The chain takes such an order as drawn, whatever the session's last winner.
		return false, nil
	}
	snap, wait := d.stickySnapshot(o, session)
	if wait {
		return true, nil
	}
	first, err := d.firstRoster(st, draw)
	if err != nil {
		return false, err
	}
	params := d.params.Load().Sticky
	ord, err := dispatchdraw.NewOrderForPool(draw.Drawn, draw.Pool, first, snap, params, o.signed.GetOrder().GetEarliestSubmitHeight(), st.Sequence)
	if err != nil {
		return false, err
	}
	if !slices.Equal(ord.Members, st.Members) {
		return false, d.waitForNextEpoch(ctx, st, "the session's sticky state changed since the first round of the sequence")
	}
	anchor, run := ord.Sticky(ord.StickyRank)
	st.StickyApplied, st.StickyRank, st.StickyAnchor, st.StickyRun = ord.StickyApplied, ord.StickyRank, anchor, run
	o.draw = ord
	return false, nil
}

func (d *Dispatcher) waitForNextEpoch(ctx context.Context, st *orderState, why string) error {
	d.log.Warn("resent order waits for the next epoch", "session_id", st.SessionID, "order_sequence", st.Sequence, "epoch", st.Epoch.Number, "why", why)
	return d.epochExhausted(ctx, st.SessionID, st.Sequence, st.Epoch.Number, why)
}

// samePool reports whether two orders are of the same members with the same weights. The draw of
// one VRF output over the same members is the same.
func samePool(a, b []dispatch.RosterMember) bool {
	bySlot := func(ms []dispatch.RosterMember) []dispatch.RosterMember {
		return slices.SortedFunc(slices.Values(ms), func(x, y dispatch.RosterMember) int { return cmp.Compare(x.Slot, y.Slot) })
	}
	return slices.Equal(bySlot(a), bySlot(b))
}

// firstRoster is the roster the stickiness of st is decided against: that of its first round, or,
// under stakeless admission, where a round's roster holds only its pass, the whole pool.
func (d *Dispatcher) firstRoster(st *orderState, draw *dispatchdraw.Draw) (*dispatchdraw.Roster, error) {
	if draw.Epoch.StakelessAdmission {
		return dispatchdraw.PoolRoster(draw.Pool), nil
	}
	var msg taskv1.DispatchRosterV1
	if err := proto.Unmarshal(st.Rounds[0].Roster, &msg); err != nil {
		return nil, fmt.Errorf("stored roster of round 0: %w", err)
	}
	return dispatchdraw.RestoreRoster(d.cfg.ChainID, [32]byte(st.Rounds[0].RootDigest), &msg)
}
