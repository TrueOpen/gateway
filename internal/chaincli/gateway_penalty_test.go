package chaincli

import (
	"context"
	"errors"
	"testing"

	"connectrpc.com/connect"

	stakebookv1 "github.com/TrueOpen/nexus/gen/trueopen/stakebook/v1"
	"github.com/TrueOpen/nexus/gen/trueopen/stakebook/v1/stakebookv1connect"
)

type fakeStakeQuery struct {
	stakebookv1connect.QueryClient
	err     error
	penalty *stakebookv1.GatewayPenaltyState
}

func (f fakeStakeQuery) Params(context.Context, *connect.Request[stakebookv1.QueryParamsRequest]) (*connect.Response[stakebookv1.QueryParamsResponse], error) {
	if f.err != nil {
		return nil, f.err
	}
	return connect.NewResponse(&stakebookv1.QueryParamsResponse{Params: &stakebookv1.StakebookParamsV1{GatewayFaultDrawHeight: 7}}), nil
}

func (f fakeStakeQuery) GatewayStake(context.Context, *connect.Request[stakebookv1.QueryGatewayStakeRequest]) (*connect.Response[stakebookv1.QueryGatewayStakeResponse], error) {
	if f.err != nil {
		return nil, f.err
	}
	return connect.NewResponse(&stakebookv1.QueryGatewayStakeResponse{Penalty: f.penalty}), nil
}

// A chain without the stake module has no penalties. An unreachable node is an error, so that the
// caller keeps what it read last.
func TestGatewayPenaltyReads(t *testing.T) {
	ctx := context.Background()
	c := &client{stakeQuery: fakeStakeQuery{err: connect.NewError(connect.CodeUnimplemented, errors.New("unknown service"))}}
	if p, err := c.QueryStakebookParams(ctx); err != nil || p.GetGatewayFaultDrawHeight() != 0 {
		t.Fatalf("params without the module = %v, %v", p, err)
	}
	if p, err := c.QueryGatewayPenalty(ctx, "gw"); err != nil || p != nil {
		t.Fatalf("penalty without the module = %v, %v", p, err)
	}
	c.stakeQuery = fakeStakeQuery{err: connect.NewError(connect.CodeUnavailable, errors.New("down"))}
	if _, err := c.QueryStakebookParams(ctx); err == nil {
		t.Fatal("params of an unreachable node")
	}
	if _, err := c.QueryGatewayPenalty(ctx, "gw"); err == nil {
		t.Fatal("penalty of an unreachable node")
	}
	c.stakeQuery = fakeStakeQuery{penalty: &stakebookv1.GatewayPenaltyState{GatewayAddress: "gw", StoppedSinceHeight: 9}}
	if p, err := c.QueryStakebookParams(ctx); err != nil || p.GetGatewayFaultDrawHeight() != 7 {
		t.Fatalf("params = %v, %v", p, err)
	}
	if p, err := c.QueryGatewayPenalty(ctx, "gw"); err != nil || p.GetStoppedSinceHeight() != 9 {
		t.Fatalf("penalty = %v, %v", p, err)
	}
	if _, err := c.QueryGatewayPenalty(ctx, "other"); err == nil {
		t.Fatal("penalty of another gateway accepted")
	}
	c.stakeQuery = fakeStakeQuery{}
	if p, err := c.QueryGatewayPenalty(ctx, "gw"); err != nil || p != nil {
		t.Fatalf("no penalty = %v, %v", p, err)
	}
}
