package ops

import (
	"context"
	"errors"
	"math/big"
	"testing"

	"github.com/TrueOpen/nexus/internal/chaincli"
	"github.com/TrueOpen/nexus/internal/opsmetrics"
)

func TestFeeCoverStopsNewOrdersWhileNothingCanBeSent(t *testing.T) {
	cover := func(gas uint64, balance int64) chaincli.FeeCover {
		return chaincli.FeeCover{Enforced: true, AvailableGas: gas, MaxTxGas: 30, TxFee: big.NewInt(100), Balance: big.NewInt(balance)}
	}
	var answer chaincli.FeeCover
	var failure error
	f := NewFeeCover(func(context.Context) (chaincli.FeeCover, error) { return answer, failure }, opsmetrics.New(), nil)
	if f.Closed() || (*FeeCover)(nil).Closed() {
		t.Fatal("closed before the first answer")
	}
	for i, step := range []struct {
		answer chaincli.FeeCover
		err    error
		closed bool
	}{
		{answer: chaincli.FeeCover{}, closed: false},
		{answer: cover(30, 0), closed: false},
		{answer: cover(29, 100), closed: false},
		{answer: cover(29, 99), closed: true},
		{err: errors.New("down"), closed: true},
		{answer: cover(59, 199), closed: true},
		{answer: cover(60, 0), closed: false},
		{err: errors.New("down"), closed: false},
		{answer: cover(0, 0), closed: true},
		{answer: cover(0, 200), closed: false},
		{answer: cover(0, 0), closed: true},
		{answer: chaincli.FeeCover{}, closed: false},
	} {
		answer, failure = step.answer, step.err
		f.check(context.Background())
		if f.Closed() != step.closed {
			t.Fatalf("step %d: closed = %v", i, f.Closed())
		}
	}
}
