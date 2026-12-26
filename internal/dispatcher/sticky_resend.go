package dispatcher

import (
	"context"
	"fmt"
	"slices"

	"google.golang.org/protobuf/proto"

	taskv1 "github.com/TrueOpen/nexus/gen/trueopen/task/v1"
	"github.com/TrueOpen/nexus/internal/dispatchdraw"
	"github.com/TrueOpen/nexus/internal/inflight"
)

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
// It reports wait while an earlier order of the session has no winner yet. An order with one of
// the experimental preference switches on does not follow the draw alone and is left as it is.
// Caller holds o.mu.
func (d *Dispatcher) recheckSticky(ctx context.Context, o *order, session inflight.Session, draw *dispatchdraw.Draw) (wait bool, reason error) {
	st := o.st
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
		d.log.Warn("resent order waits for the next epoch: the session's sticky state changed since its first round",
			"session_id", st.SessionID, "order_sequence", st.Sequence, "epoch", st.Epoch.Number)
		return false, d.epochExhausted(ctx, st.SessionID, st.Sequence, st.Epoch.Number, "the session's sticky state changed since the first round of the sequence")
	}
	anchor, run := ord.Sticky(ord.StickyRank)
	st.StickyApplied, st.StickyRank, st.StickyAnchor, st.StickyRun = ord.StickyApplied, ord.StickyRank, anchor, run
	o.draw = ord
	return false, nil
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
