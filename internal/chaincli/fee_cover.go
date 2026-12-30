package chaincli

import (
	"context"
	"fmt"
	"math/big"
	"net/http"
	"strings"

	"connectrpc.com/connect"

	bankv1beta1 "cosmossdk.io/api/cosmos/bank/v1beta1"

	hubv1 "github.com/TrueOpen/nexus/gen/trueopen/hub/v1"
)

// FeeCover is what a gateway has to get its dispatch records on chain with: the rest of its
// fee-free gas allowance and the balance of the account that signs.
type FeeCover struct {
	// Enforced: blocks enforce a transaction policy. The fields below are set only then.
	Enforced bool
	// AvailableGas is what is left of the allowance, MaxTxGas the most one transaction takes of it.
	AvailableGas, MaxTxGas uint64
	// TxFee is what a transaction of MaxTxGas costs; Balance is in the same denom.
	TxFee, Balance *big.Int
}

// Covers reports whether txs of the largest transactions can be sent, from the allowance or paid.
func (f FeeCover) Covers(txs uint64) bool {
	if !f.Enforced || f.AvailableGas/f.MaxTxGas >= txs {
		return true
	}
	return f.Balance.Cmp(new(big.Int).Mul(f.TxFee, new(big.Int).SetUint64(txs))) >= 0
}

type bankBalanceClient interface {
	Balance(context.Context, *connect.Request[bankv1beta1.QueryBalanceRequest]) (*connect.Response[bankv1beta1.QueryBalanceResponse], error)
}

type cosmosBankClient struct {
	balance *connect.Client[bankv1beta1.QueryBalanceRequest, bankv1beta1.QueryBalanceResponse]
}

func (c *cosmosBankClient) Balance(ctx context.Context, req *connect.Request[bankv1beta1.QueryBalanceRequest]) (*connect.Response[bankv1beta1.QueryBalanceResponse], error) {
	return c.balance.CallUnary(ctx, req)
}

func newCosmosBankClient(httpClient *http.Client, baseURL string, options ...connect.ClientOption) bankBalanceClient {
	return &cosmosBankClient{balance: connect.NewClient[bankv1beta1.QueryBalanceRequest, bankv1beta1.QueryBalanceResponse](
		httpClient, strings.TrimRight(baseURL, "/")+"/cosmos.bank.v1beta1.Query/Balance", options...,
	)}
}

// QueryFeeCover reads the FeeCover of gateway, whose transactions payer signs. A chain without
// the query has no policy.
func (c *client) QueryFeeCover(ctx context.Context, gateway, payer string) (FeeCover, error) {
	policy, err := c.hubQuery.TxPolicy(ctx, connect.NewRequest(&hubv1.QueryTxPolicyRequest{}))
	if connect.CodeOf(err) == connect.CodeUnimplemented {
		return FeeCover{}, nil
	}
	if err != nil {
		return FeeCover{}, applicationQueryError("transaction policy", err)
	}
	params := policy.Msg.GetPolicy().GetParams()
	if params.GetRuleVersion() == 0 {
		return FeeCover{}, nil
	}
	if params.GetMaxExemptTxGasGateway() == 0 || params.GetMinGasPriceDenominator() == 0 || policy.Msg.GetFeeDenom() == "" {
		return FeeCover{}, fmt.Errorf("query transaction policy: incomplete answer")
	}
	quota, err := c.hubQuery.ProtocolQuota(ctx, connect.NewRequest(&hubv1.QueryProtocolQuotaRequest{
		HolderAddress: gateway, BucketKind: hubv1.ProtocolQuotaBucketKind_PROTOCOL_QUOTA_BUCKET_KIND_GATEWAY,
	}))
	if err != nil {
		return FeeCover{}, applicationQueryError("protocol quota", err)
	}
	bank, err := c.bank.Balance(ctx, connect.NewRequest(&bankv1beta1.QueryBalanceRequest{Address: payer, Denom: policy.Msg.GetFeeDenom()}))
	if err != nil {
		return FeeCover{}, applicationQueryError("balance", err)
	}
	balance := new(big.Int)
	if amount := bank.Msg.GetBalance().GetAmount(); amount != "" {
		if _, ok := balance.SetString(amount, 10); !ok {
			return FeeCover{}, fmt.Errorf("query balance: %q is not an amount", amount)
		}
	}
	fee := new(big.Int).Mul(new(big.Int).SetUint64(params.GetMaxExemptTxGasGateway()), new(big.Int).SetUint64(params.GetMinGasPriceNumerator()))
	denominator := new(big.Int).SetUint64(params.GetMinGasPriceDenominator())
	fee.Add(fee, new(big.Int).Sub(denominator, big.NewInt(1)))
	return FeeCover{Enforced: true, AvailableGas: quota.Msg.GetAvailableGas(), MaxTxGas: params.GetMaxExemptTxGasGateway(),
		TxFee: fee.Quo(fee, denominator), Balance: balance}, nil
}
