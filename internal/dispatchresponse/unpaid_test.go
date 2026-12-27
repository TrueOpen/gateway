package dispatchresponse

import (
	"testing"

	"github.com/TrueOpen/nexus/internal/chaincli"
)

// An answer refused for its fee does not count against maxSends: it goes again with the same gas.
func TestAnswerRefusedForItsFeeGoesAgain(t *testing.T) {
	e := newEnv(t)
	e.put(evidenceOrder(t, false, []attemptSpec{{op: op7, sent: true, outcome: outcomeTimeout}}))
	e.claim(ticketHash(0, 0), op7, 400)
	const rounds = 2 * maxSends
	for h := uint64(151); h < 151+rounds*resubmitBlocks; h++ {
		e.block(h)
		e.tx.mu.Lock()
		for _, hash := range e.tx.hashes {
			e.chain.txResults[string(hash)] = chaincli.TxResult{TxHash: hash, Code: 13, Codespace: "sdk", RawLog: "insufficient fee"}
		}
		e.tx.mu.Unlock()
	}
	if len(e.tx.gas) != rounds || e.tx.gas[rounds-1] != e.tx.gas[0] {
		t.Fatalf("gas = %v, want %d sends with the same gas", e.tx.gas, rounds)
	}
}
