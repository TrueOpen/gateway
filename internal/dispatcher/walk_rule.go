package dispatcher

import (
	taskv1 "github.com/TrueOpen/nexus/gen/trueopen/task/v1"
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
