package chaincli

import "testing"

func TestUnpaidIsOnlyARefusalOfTheFee(t *testing.T) {
	for _, tc := range []struct {
		res  TxResult
		want bool
	}{
		{TxResult{Code: 13, Codespace: "sdk", RawLog: "insufficient fee"}, true},
		{TxResult{Code: 5, Codespace: "sdk", RawLog: "insufficient funds"}, true},
		{TxResult{Code: 5, Codespace: "sdk", RawLog: "failed to execute message; message index: 0: insufficient funds"}, false},
		{TxResult{Code: 13, Codespace: "sdk", RawLog: "failed to execute message; message index: 0: insufficient fee"}, false},
		{TxResult{Code: 5, Codespace: "task"}, false},
		{TxResult{Code: 13, Codespace: "task"}, false},
		{TxResult{Code: 5}, false},
		{TxResult{}, false},
	} {
		if got := Unpaid(tc.res); got != tc.want {
			t.Errorf("Unpaid(%+v) = %v, want %v", tc.res, got, tc.want)
		}
	}
}
