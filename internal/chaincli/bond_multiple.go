package chaincli

import (
	"context"
	"strconv"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	hubv1 "github.com/TrueOpen/nexus/gen/trueopen/hub/v1"
)

// WorkerBondOrderValueMultipleField is the field number of hub.v1 ServiceParamsV1
// worker_bond_order_value_multiple: a Worker takes an order only while its bond in force is at
// least that many times the order's value (worker_max + verify_max). 0 is no such rule.
const WorkerBondOrderValueMultipleField protowire.Number = 29

// WorkerBondMultipleReader is implemented by clients that can read worker_bond_order_value_multiple.
type WorkerBondMultipleReader interface {
	QueryWorkerBondOrderValueMultiple(ctx context.Context) (WorkerBondMultiple, error)
}

// WorkerBondMultiple is the rule with the bond the chain credits every Worker with on top of its
// own (no_bond.waived_bond).
type WorkerBondMultiple struct {
	Multiple   uint32
	WaivedBond uint64
}

// QueryWorkerBondOrderValueMultiple reads worker_bond_order_value_multiple from the Hub
// parameters; a chain without the parameter answers 0, no rule.
func (c *client) QueryWorkerBondOrderValueMultiple(ctx context.Context) (WorkerBondMultiple, error) {
	resp, err := c.hubQuery.Params(ctx, connect.NewRequest(&hubv1.QueryHubParamsRequest{}))
	if err != nil {
		return WorkerBondMultiple{}, applicationQueryError("hub params", err)
	}
	params := resp.Msg.GetParams()
	return WorkerBondMultiple{Multiple: WorkerBondOrderValueMultiple(params.GetService()), WaivedBond: waivedBond(params)}, nil
}

// WaivedBondReader is implemented by clients that can read no_bond.waived_bond.
type WaivedBondReader interface {
	QueryWaivedBond(ctx context.Context) (uint64, error)
}

// QueryWaivedBond reads no_bond.waived_bond from the Hub parameters: the bond the chain credits
// every registered Worker with. 0 on a chain where a Worker needs a bond of its own.
func (c *client) QueryWaivedBond(ctx context.Context) (uint64, error) {
	resp, err := c.hubQuery.Params(ctx, connect.NewRequest(&hubv1.QueryHubParamsRequest{}))
	if err != nil {
		return 0, applicationQueryError("hub params", err)
	}
	return waivedBond(resp.Msg.GetParams()), nil
}

// QueryWaivedBond of the stub reports none.
func (c *stubClient) QueryWaivedBond(context.Context) (uint64, error) { return 0, nil }

// waivedBond is no_bond.waived_bond of params; an amount that is no u64 counts as none, which
// only makes the checks stricter than the chain's.
func waivedBond(params *hubv1.HubParamsV2) uint64 {
	amount, err := strconv.ParseUint(params.GetNoBond().GetWaivedBond().GetAtomicUnits(), 10, 64)
	if err != nil {
		return 0
	}
	return amount
}

// QueryWorkerBondOrderValueMultiple of the stub reports no rule.
func (c *stubClient) QueryWorkerBondOrderValueMultiple(context.Context) (WorkerBondMultiple, error) {
	return WorkerBondMultiple{}, nil
}

// WorkerBondOrderValueMultiple returns field 29 of a ServiceParamsV1: through its descriptor when
// the generated code knows the field, else from the unknown fields the decoder kept (code
// generated from a wire release before the field). 0 when absent.
func WorkerBondOrderValueMultiple(service proto.Message) uint32 {
	if service == nil {
		return 0
	}
	m := service.ProtoReflect()
	if !m.IsValid() {
		return 0
	}
	if fd := m.Descriptor().Fields().ByNumber(WorkerBondOrderValueMultipleField); fd != nil {
		return uint32(m.Get(fd).Uint())
	}
	var value uint32
	for b := []byte(m.GetUnknown()); len(b) > 0; {
		number, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return 0
		}
		b = b[n:]
		if number == WorkerBondOrderValueMultipleField && typ == protowire.VarintType {
			v, n := protowire.ConsumeVarint(b)
			if n < 0 || v > 0xffffffff {
				return 0
			}
			value, b = uint32(v), b[n:] // the last occurrence wins, as for a decoded field
			continue
		}
		n = protowire.ConsumeFieldValue(number, typ, b)
		if n < 0 {
			return 0
		}
		b = b[n:]
	}
	return value
}
