package app

import (
	"context"
	"log/slog"

	stakebookv1 "github.com/TrueOpen/nexus/gen/trueopen/stakebook/v1"
	"github.com/TrueOpen/nexus/internal/chaincli"
)

// gatewayFaults is what this Builder needs of the parameters of the gateway penalties.
type gatewayFaults struct {
	// on reports whether any kind of fault leads to a penalty.
	on bool
	// draw is gateway_fault_draw_height, or 0.
	draw uint64
}

// gatewayPenaltyReads reads the gateway penalties of the chain the dispatch records go to. Without
// a reader the chain has none.
type gatewayPenaltyReads struct{ chain chaincli.GatewayPenaltyReader }

func gatewayPenalties(deps orderDispatchDeps) gatewayPenaltyReads {
	reader, _ := deps.TaskChain.(chaincli.GatewayPenaltyReader)
	return gatewayPenaltyReads{chain: reader}
}

func (r gatewayPenaltyReads) read(ctx context.Context) (gatewayFaults, error) {
	if r.chain == nil {
		return gatewayFaults{}, nil
	}
	p, err := r.chain.QueryStakebookParams(ctx)
	if err != nil {
		return gatewayFaults{}, err
	}
	return gatewayFaults{
		on:   p.GetGatewayFaultDoubleDispatchHeight() != 0 || p.GetGatewayFaultDrawHeight() != 0 || p.GetGatewayFaultInputMismatchHeight() != 0,
		draw: p.GetGatewayFaultDrawHeight(),
	}, nil
}

// params is read at the start. Until the heights were read once, the penalty record is watched as
// if there were some.
func (r gatewayPenaltyReads) params(ctx context.Context, log *slog.Logger) (gatewayFaults, error) {
	faults, err := r.read(ctx)
	if err != nil {
		log.Warn("gateway fault heights not read yet", "err", err)
		return gatewayFaults{on: true}, err
	}
	return faults, nil
}

func (r gatewayPenaltyReads) penalty(builder string) func(context.Context) (*stakebookv1.GatewayPenaltyState, error) {
	if r.chain == nil {
		return nil
	}
	return func(ctx context.Context) (*stakebookv1.GatewayPenaltyState, error) {
		return r.chain.QueryGatewayPenalty(ctx, builder)
	}
}
