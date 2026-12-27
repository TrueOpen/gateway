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

// Whatever price the node reports, a transaction pays at most chain.max_fee_amount.
func TestFeeIsNeverAboveTheMaximum(t *testing.T) {
	chain := newFeeChain(big.NewRat(1_000_000, 1))
	sub, _ := feeSubmitter(t, chain)
	if fee := sub.txFee(1_000_000); fee != "200000000" {
		t.Fatalf("fee %s, want the default maximum", fee)
	}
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
