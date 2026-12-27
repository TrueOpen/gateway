package coordinator

import (
	"context"
	"math/big"
	"testing"

	hubv1 "github.com/TrueOpen/nexus/gen/trueopen/hub/v1"
	"github.com/TrueOpen/nexus/internal/chaincli"
)

// repricedChain is a node whose price changed after it was cached.
type repricedChain struct {
	*feeChain
	fresh *big.Rat
}

func (c *repricedChain) ExpireGasPrice() { c.price = c.fresh }

// A transaction refused for its fee is signed again once when the chain's price, read again, is
// another one; at the same price the refusal stands.
func TestRefusedFeeIsPaidAtThePriceReadAgain(t *testing.T) {
	for _, tc := range []struct {
		name  string
		fresh *big.Rat
		sent  int
	}{{"raised", big.NewRat(1, 200), 1}, {"unchanged", new(big.Rat), 0}} {
		t.Run(tc.name, func(t *testing.T) {
			chain := newFeeChain(new(big.Rat))
			chain.refuseZero = func(string) bool { return true }
			sub, address := feeSubmitter(t, chain)
			sub.chain = &repricedChain{feeChain: chain, fresh: tc.fresh}
			for i, send := range []func() error{
				func() error {
					_, err := sub.SubmitBatchReceipts(context.Background(), i3BatchMsg(address), 85_000, nil)
					return err
				},
				func() error {
					chain.price = new(big.Rat)
					_, err := sub.SubmitMsg(context.Background(), "MsgUpdateServiceDescriptor", chaincli.TypeURLMsgUpdateServiceDescriptor, &hubv1.MsgUpdateServiceDescriptor{})
					return err
				},
			} {
				if err := send(); (err == nil) != (tc.sent == 1) {
					t.Fatalf("submission %d: err = %v", i, err)
				}
				if chain.refused != i+1 || len(chain.broadcast) != tc.sent*(i+1) {
					t.Fatalf("submission %d: refused %d, accepted %d", i, chain.refused, len(chain.broadcast))
				}
			}
			if tc.sent == 1 {
				if _, fee := feeOf(t, chain.broadcast[0]); fee != "425" {
					t.Fatalf("fee %q, want 425", fee)
				}
			}
		})
	}
}

// The maximum follows the price up to ten times at once; a price that jumps further is not paid,
// and none is above chain.max_fee_amount.
func TestFeeIsNeverAboveTheMaximum(t *testing.T) {
	chain := newFeeChain(new(big.Rat))
	sub, _ := feeSubmitter(t, chain)
	for _, step := range []struct {
		price *big.Rat
		want  string
	}{
		{new(big.Rat), "0"},
		{big.NewRat(21, 4), "157500000"},
		{big.NewRat(105, 2), "1575000000"},
		{big.NewRat(1_000_000, 1), "15750000000"},
		{big.NewRat(525, 1), "15750000000"},
		{big.NewRat(5_250, 1), "157500000000"},
	} {
		chain.price = step.price
		if fee := sub.txFee(30_000_000); fee != step.want {
			t.Fatalf("price %s: fee %s, want %s", step.price, fee, step.want)
		}
	}
	chain.price = big.NewRat(1_000_000, 1)
	sub.chainCfg.MaxFeeAmount = "700"
	if fee := sub.txFee(1_000_000); fee != "700" {
		t.Fatalf("fee %s, want 700", fee)
	}
	if p := sub.withGas(chaincli.TxParams{}, 5); p.FeeAmount != "700" {
		t.Fatalf("fee %s, want 700", p.FeeAmount)
	}
	chain.price = big.NewRat(1, 200)
	if fee := sub.txFee(1_000); fee != "5" {
		t.Fatalf("fee %s, want 5", fee)
	}
}
