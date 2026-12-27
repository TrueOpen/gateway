package chaincli

import (
	"context"
	"fmt"

	"connectrpc.com/connect"

	stakebookv1 "github.com/TrueOpen/nexus/gen/trueopen/stakebook/v1"
)

// GatewayPenaltyReader is implemented by clients that can read the stake module.
type GatewayPenaltyReader interface {
	// QueryStakebookParams reads the parameters of the stake module. A chain without the module
	// has the zero value.
	QueryStakebookParams(ctx context.Context) (*stakebookv1.StakebookParamsV1, error)
	// QueryGatewayPenalty reads the penalty record of a gateway: nil without one, and on a chain
	// that keeps none.
	QueryGatewayPenalty(ctx context.Context, gateway string) (*stakebookv1.GatewayPenaltyState, error)
}

// QueryStakebookParams implements GatewayPenaltyReader.
func (c *client) QueryStakebookParams(ctx context.Context) (*stakebookv1.StakebookParamsV1, error) {
	resp, err := c.stakeQuery.Params(ctx, connect.NewRequest(&stakebookv1.QueryParamsRequest{}))
	switch {
	case connect.CodeOf(err) == connect.CodeUnimplemented:
		return &stakebookv1.StakebookParamsV1{}, nil
	case err != nil:
		return nil, applicationQueryError("stakebook params", err)
	case resp.Msg.GetParams() == nil:
		return nil, fmt.Errorf("query stakebook params: the response has none")
	}
	return resp.Msg.GetParams(), nil
}

// QueryGatewayPenalty implements GatewayPenaltyReader.
func (c *client) QueryGatewayPenalty(ctx context.Context, gateway string) (*stakebookv1.GatewayPenaltyState, error) {
	resp, err := c.stakeQuery.GatewayStake(ctx, connect.NewRequest(&stakebookv1.QueryGatewayStakeRequest{GatewayAddress: gateway}))
	switch code := connect.CodeOf(err); {
	case err != nil && (code == connect.CodeUnimplemented || code == connect.CodeNotFound):
		return nil, nil
	case err != nil:
		return nil, applicationQueryError("gateway stake", err)
	}
	penalty := resp.Msg.GetPenalty()
	if penalty != nil && penalty.GetGatewayAddress() != gateway {
		return nil, fmt.Errorf("query gateway stake: the response is about another gateway")
	}
	return penalty, nil
}
