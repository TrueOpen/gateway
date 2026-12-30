package chaincli

import (
	"context"
	"errors"
	"testing"

	"connectrpc.com/connect"

	bankv1beta1 "cosmossdk.io/api/cosmos/bank/v1beta1"
	basev1beta1 "cosmossdk.io/api/cosmos/base/v1beta1"

	hubv1 "github.com/TrueOpen/nexus/gen/trueopen/hub/v1"
	"github.com/TrueOpen/nexus/gen/trueopen/hub/v1/hubv1connect"
)

type policyChain struct {
	hubv1connect.QueryClient
	policy    *hubv1.QueryTxPolicyResponse
	err       error
	available uint64
	balance   string
	asked     []string
}

func (p *policyChain) TxPolicy(context.Context, *connect.Request[hubv1.QueryTxPolicyRequest]) (*connect.Response[hubv1.QueryTxPolicyResponse], error) {
	return connect.NewResponse(p.policy), p.err
}

func (p *policyChain) ProtocolQuota(_ context.Context, r *connect.Request[hubv1.QueryProtocolQuotaRequest]) (*connect.Response[hubv1.QueryProtocolQuotaResponse], error) {
	p.asked = append(p.asked, r.Msg.GetHolderAddress(), r.Msg.GetBucketKind().String())
	return connect.NewResponse(&hubv1.QueryProtocolQuotaResponse{AvailableGas: p.available}), nil
}

func (p *policyChain) Balance(_ context.Context, r *connect.Request[bankv1beta1.QueryBalanceRequest]) (*connect.Response[bankv1beta1.QueryBalanceResponse], error) {
	p.asked = append(p.asked, r.Msg.GetAddress(), r.Msg.GetDenom())
	return connect.NewResponse(&bankv1beta1.QueryBalanceResponse{Balance: &basev1beta1.Coin{Denom: r.Msg.GetDenom(), Amount: p.balance}}), nil
}

func TestQueryFeeCover(t *testing.T) {
	enforced := &hubv1.QueryTxPolicyResponse{FeeDenom: "uto1", Policy: &hubv1.TxPolicyState{Params: &hubv1.TxPolicyParamsV1{
		RuleVersion: 1, MinGasPriceNumerator: 21, MinGasPriceDenominator: 4, MaxExemptTxGasGateway: 30_000_001}}}
	chain := &policyChain{policy: enforced, available: 60_000_002, balance: "157500006"}
	c := &client{hubQuery: chain, bank: chain}
	cover, err := c.QueryFeeCover(context.Background(), "gateway", "service")
	if err != nil || !cover.Enforced || cover.TxFee.String() != "157500006" || cover.Balance.String() != "157500006" || cover.AvailableGas != 60_000_002 {
		t.Fatalf("QueryFeeCover = %+v, %v", cover, err)
	}
	if want := []string{"gateway", "PROTOCOL_QUOTA_BUCKET_KIND_GATEWAY", "service", "uto1"}; len(chain.asked) != 4 || chain.asked[0] != want[0] || chain.asked[1] != want[1] || chain.asked[2] != want[2] || chain.asked[3] != want[3] {
		t.Fatalf("asked %v, want %v", chain.asked, want)
	}
	if !cover.Covers(2) || cover.Covers(3) {
		t.Fatal("two transactions are covered by the allowance, three are not")
	}
	chain.available = 0
	if cover, _ = c.QueryFeeCover(context.Background(), "gateway", "service"); !cover.Covers(1) || cover.Covers(2) {
		t.Fatal("the balance pays for one transaction")
	}

	chain.err = connect.NewError(connect.CodeUnimplemented, errors.New("unknown method"))
	if cover, err = c.QueryFeeCover(context.Background(), "gateway", "service"); err != nil || !cover.Covers(100) {
		t.Fatalf("a chain without a policy: %+v, %v", cover, err)
	}
	chain.err = connect.NewError(connect.CodeUnavailable, errors.New("down"))
	if _, err = c.QueryFeeCover(context.Background(), "gateway", "service"); err == nil {
		t.Fatal("an unreadable policy is not an absent one")
	}
	chain.policy, chain.err = &hubv1.QueryTxPolicyResponse{Policy: &hubv1.TxPolicyState{}}, nil
	if cover, err = c.QueryFeeCover(context.Background(), "gateway", "service"); err != nil || cover.Enforced {
		t.Fatalf("a policy that is off: %+v, %v", cover, err)
	}
}
