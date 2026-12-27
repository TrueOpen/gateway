package config

import (
	"math/big"
	"testing"
)

func TestMaxFeeAmount(t *testing.T) {
	for value, ok := range map[string]bool{"": true, "1": true, " 5000 ": true, "0": false, "-1": false, "1.5": false, "x": false} {
		if err := (ChainConfig{MaxFeeAmount: value}).ValidateFee(); (err == nil) != ok {
			t.Errorf("max_fee_amount %q: %v", value, err)
		}
	}
	c := ChainConfig{MaxFeeAmount: "100"}
	for fee, want := range map[string]string{"99": "99", "100": "100", "101": "100", "0": "0", "": ""} {
		if got := c.CapFee(fee, big.NewRat(1_000, 1)); got != want {
			t.Errorf("CapFee(%q) = %q, want %q", fee, got, want)
		}
	}
	for _, tc := range []struct {
		price *big.Rat
		want  string
	}{{nil, "200000000"}, {new(big.Rat), "200000000"}, {big.NewRat(1, 200), "200000000"}, {big.NewRat(21, 4), "1575000000"}} {
		if got := (ChainConfig{}).CapFee("999999999999", tc.price); got != tc.want {
			t.Errorf("cap at price %v: %q, want %q", tc.price, got, tc.want)
		}
	}
}
