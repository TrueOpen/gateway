package recorder

import "testing"

// A record transaction refused for its fee had no effect: its entries go out again after a
// short pause that doubles up to maxUnpaidPauseBlocks, and starts over once one succeeded.
func TestRecordsRefusedForTheirFeeGoOutAgainSoon(t *testing.T) {
	e := newEnv(t)
	e.record(bundle(0xaa, 0, 1, 500))
	height := uint64(10)
	e.block(height)
	for i, code := range []uint32{13, 5, 13} {
		_, raw := e.lastSent()
		e.fail(raw, int64(height+1), "sdk", code)
		height++
		e.block(height)
		pause := uint64(maxUnpaidPauseBlocks)
		if i == 0 {
			pause = unpaidPauseBlocks
		}
		e.block(height + pause - 1)
		if msgs, _ := e.tx.sent(); len(msgs) != i+1 {
			t.Fatalf("refusal %d: %d transactions during the pause", i, len(msgs))
		}
		height += pause
		e.block(height)
		if msgs, _ := e.tx.sent(); len(msgs) != i+2 {
			t.Fatalf("refusal %d: %d transactions after a pause of %d blocks", i, len(msgs), pause)
		}
	}
	msg, raw := e.lastSent()
	e.chain.execute(raw, executed(t, msg, int64(height+1), ok()))
	e.block(height + 1)
	if e.r.sizing.unpaidPause != 0 {
		t.Fatal("the pause did not start over")
	}
}
