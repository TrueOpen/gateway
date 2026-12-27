package coordinator

import (
	"context"
	"math/big"
	"slices"
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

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

// simulatingChain takes the fee while it simulates, from a signer without a balance.
type simulatingChain struct {
	*feeChain
	t    *testing.T
	fees []string
}

func (c *simulatingChain) Simulate(_ context.Context, tx []byte) (chaincli.SimResult, error) {
	_, fee := feeOf(c.t, tx)
	c.fees = append(c.fees, fee)
	if fee != "" {
		return chaincli.SimResult{Error: "spendable balance 0uusdc is smaller than " + fee + "uusdc: insufficient funds"}, nil
	}
	return chaincli.SimResult{OK: true, GasEstimate: 300_000}, nil
}

// A gateway without a balance gets the gas of its protocol messages: they are simulated without a
// fee, as they are first sent. Any other message is simulated with its fee.
func TestProtocolMessagesAreSimulatedWithoutAFee(t *testing.T) {
	base := newFeeChain(big.NewRat(1, 200))
	sub, address := feeSubmitter(t, base)
	chain := &simulatingChain{feeChain: base, t: t}
	sub.chain = chain
	ctx := context.Background()
	for range 2 { // with and without a cached sequence
		if sim, err := sub.SimulateBatchReceipts(ctx, i3BatchMsg(address)); err != nil || !sim.OK {
			t.Fatalf("batch: %+v, %v", sim, err)
		}
		if err := sub.refreshSequence(ctx); err != nil {
			t.Fatal(err)
		}
	}
	gas := sub.formulaGasLocked(ctx, "MsgRecordDispatch", 200_000, func(p chaincli.TxParams) ([]byte, error) {
		return chaincli.BuildSignedTx(sub.signer, p, mustAny(t, chaincli.TypeURLMsgBatchSubmitInferReceipts, i3BatchMsg(address)))
	})
	if gas <= 200_000 {
		t.Fatalf("the record is signed with %d gas, not with what the simulation asks for", gas)
	}
	if _, err := sub.simulateAnyLocked(ctx, mustAny(t, chaincli.TypeURLMsgUpdateServiceDescriptor, &hubv1.MsgUpdateServiceDescriptor{})); err != nil {
		t.Fatal(err)
	}
	if want := []string{"", "", "", "5000"}; !slices.Equal(chain.fees, want) {
		t.Fatalf("simulated fees %q, want %q", chain.fees, want)
	}
}

func mustAny(t *testing.T, typeURL string, msg proto.Message) *anypb.Any {
	t.Helper()
	packed, err := chaincli.PackAny(typeURL, msg)
	if err != nil {
		t.Fatal(err)
	}
	return packed
}
