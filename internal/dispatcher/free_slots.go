package dispatcher

import (
	"encoding/hex"
	"fmt"
	"math"

	taskv1 "github.com/TrueOpen/nexus/gen/trueopen/task/v1"
	"github.com/TrueOpen/nexus/internal/dispatchdraw"
	"github.com/TrueOpen/nexus/internal/handraise"
)

// Free slots a new order could take, for the answer to it (Probe) and for the public statistics.
//
// A root is signed every few hundred milliseconds and the walk offers from it, so between two roots
// it still shows slots this Builder has dispatched to since. An order accepted on such a slot only
// fails later as NO_CAPACITY, which uses up its session's draw of the epoch; refused here it costs
// the user nothing and the same sequence can be sent again.

// memberPaused reports whether the chain pauses dispatch of model to operator for an order whose
// earliest_submit_height is esh (the walk's check, v1Paused).
func (d *Dispatcher) memberPaused(modelHex, operator string, esh uint64) bool {
	box := d.v1Pause.Load()
	return box != nil && operator != "" && box.g.Paused(modelHex, operator, esh)
}

// localFree is operator's free slot count now: its current handraise less what this Builder
// dispatched against it. Without a current handraise it is the leaf's own count.
func (d *Dispatcher) localFree(operator string, leaf *taskv1.StandingHandraiseV1) uint32 {
	current, ok := d.cfg.Handraises.Current(operator)
	if !ok {
		return leaf.GetFreeSlotCount()
	}
	return d.slots.free(operator, current, d.clock.Now())
}

// quotaRoom is how many more orders the last chain figure of operator leaves it: 0 while it is paused
// or at the open order limit of its freeze or review.
func (d *Dispatcher) quotaRoom(operator string) (free uint32, paused bool) {
	if q, ok := d.cfg.Quota.(quotaRoom); ok && q != nil {
		return q.Room(operator)
	}
	return math.MaxUint32, false
}

// takeable accepts an order when some Worker the root offers a free slot of is neither paused, nor
// at its open order limit, nor already dispatched to in full. pool narrows the Workers to the order's
// pool; nil when it was not read yet. Call it after probeRoot and CheckRoster, which name the other missing conditions.
func (d *Dispatcher) takeable(root *handraise.IssuedRoot, o *taskv1.TaskOrderV3, head uint64, pool *dispatchdraw.Pool) error {
	model := hex.EncodeToString(o.GetModelId())
	var open, paused, limited int
	for _, leaf := range root.Leaves {
		h := leaf.GetHandraise()
		if !leaf.GetAdmitted() || !servesOrder(h, o) || h.GetFreeSlotCount() == 0 || h.GetExpiryHeight() < head {
			continue
		}
		operator := h.GetMember().GetOperatorAddress()
		if pool != nil {
			if _, ok := pool.Member(operator); !ok {
				continue
			}
		}
		open++
		if d.memberPaused(model, operator, o.GetEarliestSubmitHeight()) {
			paused++
			continue
		}
		if room, stopped := d.quotaRoom(operator); stopped {
			paused++
			continue
		} else if room == 0 {
			limited++
			continue
		}
		if d.localFree(operator, h) > 0 {
			return nil
		}
	}
	return fmt.Errorf("%w: model %x profile %d: root %d offers free slots of %d workers, dispatch to %d of them is paused by the chain, "+
		"%d have all the open orders their freeze or review allows and the slots of the other %d are taken",
		dispatchdraw.ErrNoCapacity, o.GetModelId(), o.GetProfileVersion(), root.Root.GetRootHeight(), open, paused, limited, open-paused-limited)
}

// SlotCounter counts, for the public statistics, the slots Probe would accept a new order on: of a
// member admitted in the latest root for the profile, 0 when the root shows none free, the chain
// pauses it or it is at its open order limit.
func (d *Dispatcher) SlotCounter() dispatchdraw.SlotCounter {
	root, ok := d.cfg.Handraises.LatestRoot()
	if !ok {
		return func(string, dispatchdraw.Profile) (uint32, bool) { return 0, false }
	}
	head := d.cfg.Sessions.Head()
	admitted := make(map[string]*taskv1.StandingHandraiseV1, len(root.Leaves))
	for _, leaf := range root.Leaves {
		if h := leaf.GetHandraise(); leaf.GetAdmitted() && h.GetExpiryHeight() >= head {
			admitted[h.GetMember().GetOperatorAddress()] = h
		}
	}
	return func(operator string, p dispatchdraw.Profile) (uint32, bool) {
		if d.memberPaused(hex.EncodeToString(p.ModelID[:]), operator, head) {
			return 0, true
		}
		room, paused := d.quotaRoom(operator)
		if paused {
			return 0, true
		}
		h := admitted[operator]
		if h.GetFreeSlotCount() == 0 || !servesOrder(h, &taskv1.TaskOrderV3{ModelId: p.ModelID[:], ProfileVersion: p.Version}) {
			return 0, false
		}
		return min(d.localFree(operator, h), room), false
	}
}
