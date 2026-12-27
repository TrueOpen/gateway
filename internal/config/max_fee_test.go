package config

import "testing"

func TestMaxFeeAmount(t *testing.T) {
	for value, ok := range map[string]bool{"": true, "1": true, " 5000 ": true, "0": false, "-1": false, "1.5": false, "x": false} {
		if err := (ChainConfig{MaxFeeAmount: value}).ValidateFee(); (err == nil) != ok {
			t.Errorf("max_fee_amount %q: %v", value, err)
		}
	}
	c := ChainConfig{MaxFeeAmount: "100"}
	for fee, want := range map[string]string{"99": "99", "100": "100", "101": "100", "0": "0", "": ""} {
		if got := c.CapFee(fee); got != want {
			t.Errorf("CapFee(%q) = %q, want %q", fee, got, want)
		}
	}
	if got := (ChainConfig{}).CapFee("999999999999"); got != DefaultMaxFeeAmount {
		t.Errorf("default cap %q", got)
	}
}
