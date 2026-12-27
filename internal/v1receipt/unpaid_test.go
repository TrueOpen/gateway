package v1receipt

import (
	"context"
	"errors"
	"testing"

	taskv1 "github.com/TrueOpen/nexus/gen/trueopen/task/v1"
	"github.com/TrueOpen/nexus/internal/chaincli"
	"github.com/TrueOpen/nexus/internal/coordinator"
)

type refusingSubmitter struct {
	*fakeSubmitter
	res chaincli.TxResult
	err error
}

func (s *refusingSubmitter) SubmitAttestSlowReceipts(context.Context, *taskv1.MsgAttestSlowReceipts, uint64, func([]byte) error) (chaincli.TxResult, error) {
	return s.res, s.err
}

// Only a refusal of the fee delays the attestations of a batch; it says nothing about any of them.
// Any other refusal is handled as before: tried at the next block, each one alone.
func TestOnlyARefusedFeeDelaysAttestations(t *testing.T) {
	for _, tc := range []struct {
		name    string
		res     chaincli.TxResult
		phase   coordinator.SubmissionPhase
		delayed bool
	}{
		{"fee refused", chaincli.TxResult{Code: 13, Codespace: "sdk", RawLog: "insufficient fee"}, coordinator.SubmissionBroadcast, true},
		{"balance too low", chaincli.TxResult{Code: 5, Codespace: "sdk", RawLog: "insufficient funds"}, coordinator.SubmissionBroadcast, true},
		{"refused for another reason", chaincli.TxResult{Code: 4, Codespace: "sdk", RawLog: "unauthorized"}, coordinator.SubmissionBroadcast, false},
		{"not sent", chaincli.TxResult{}, coordinator.SubmissionPrepare, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, nil)
			svc := New(h.cfg, Deps{Store: h.store, Chain: h.chain, Outcomes: h.out, Coord: h.coord, Pauses: NewPauseSet(nil, true),
				Submit: &refusingSubmitter{h.sub, tc.res, &coordinator.SubmissionError{Phase: tc.phase, Definitive: true, Err: errors.New("refused")}}})
			var debts []*debtRecord
			for _, name := range []string{"a", "b"} {
				f := Uncovered(1, "test")
				debts = append(debts, &debtRecord{TaskID: taskIDOf(name), Units: 1, Fields: &f})
			}
			svc.sendAttestBatch(context.Background(), debts, 100)
			for _, d := range debts {
				if d.TxFailures != 1 || (d.NotBefore > 100) != tc.delayed || d.Isolate == tc.delayed {
					t.Fatalf("failures %d, not before %d, alone %v", d.TxFailures, d.NotBefore, d.Isolate)
				}
			}
		})
	}
}
