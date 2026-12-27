package recorder

import (
	"context"
	"errors"
	"testing"
	"time"

	stakebookv1 "github.com/TrueOpen/nexus/gen/trueopen/stakebook/v1"
	"github.com/TrueOpen/nexus/internal/dispatcher"
)

// A penalty that stopped this Builder refuses new tickets. The records of the orders it dispatched
// before are still sent, and a failed read changes nothing.
func TestPenaltyStopsTicketsNotRecords(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t)
	var penalty *stakebookv1.GatewayPenaltyState
	var failure error
	e.gate.cfg.Penalty = func(context.Context) (*stakebookv1.GatewayPenaltyState, error) { return penalty, failure }
	read := func() {
		t.Helper()
		if err := e.gate.RefreshPenalty(ctx); !errors.Is(err, failure) {
			t.Fatalf("refresh = %v", err)
		}
	}
	read()
	if err := e.gate.CheckBuilderKey(ctx); err != nil {
		t.Fatalf("gate without a penalty = %v", err)
	}
	penalty = &stakebookv1.GatewayPenaltyState{ExecutedCount: 1, ResumedHeight: 3}
	read()
	if err := e.gate.CheckBuilderKey(ctx); err != nil {
		t.Fatalf("gate after a resumption = %v", err)
	}
	failure = errors.New("node down")
	read()
	if err := e.gate.CheckBuilderKey(ctx); err != nil {
		t.Fatalf("a failed read stopped the gate: %v", err)
	}
	penalty, failure = &stakebookv1.GatewayPenaltyState{PendingFaults: 1, StoppedSinceHeight: 9}, nil
	read()
	if err := e.gate.CheckBuilderKey(ctx); !errors.Is(err, dispatcher.ErrGatewayStopped) {
		t.Fatalf("stopped gate = %v", err)
	}
	e.record(bundle(0xaa, 0, 1, 50))
	e.block(10)
	if msgs, _ := e.tx.sent(); len(msgs) != 1 {
		t.Fatalf("%d records sent while stopped, want 1", len(msgs))
	}
	failure = errors.New("node down")
	read()
	if err := e.gate.CheckBuilderKey(ctx); !errors.Is(err, dispatcher.ErrGatewayStopped) {
		t.Fatalf("a failed read opened the gate: %v", err)
	}
	penalty, failure = nil, nil
	read()
	if err := e.gate.CheckBuilderKey(ctx); err != nil {
		t.Fatalf("gate after the fault was cancelled = %v", err)
	}
}

// The record is read at every block while the chain penalizes faults or this Builder is stopped,
// else every compensationRefreshBlocks blocks, and never holds up the block.
func TestPenaltyIsReadByBlock(t *testing.T) {
	reads := make(chan struct{})
	g := NewGate(GateConfig{Keys: &fakeKeys{}, Builder: builder, Account: newEnv(t).account.read,
		Penalty: func(ctx context.Context) (*stakebookv1.GatewayPenaltyState, error) {
			select {
			case reads <- struct{}{}:
				return nil, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}})
	block := func(height uint64, want bool) {
		t.Helper()
		g.onBlock(context.Background(), height)
		if !want {
			if g.reading.Load() {
				t.Fatalf("read at height %d", height)
			}
			return
		}
		select {
		case <-reads:
		case <-time.After(2 * time.Second):
			t.Fatalf("not read at height %d", height)
		}
		for g.reading.Load() {
			time.Sleep(time.Millisecond)
		}
	}
	block(compensationRefreshBlocks+1, false)
	block(2*compensationRefreshBlocks, true)
	g.WatchPenalty(true)
	block(2*compensationRefreshBlocks+1, true)
	block(2*compensationRefreshBlocks+2, true)
	g.WatchPenalty(false)
	block(2*compensationRefreshBlocks+3, false)
	g.stopped = 5
	block(2*compensationRefreshBlocks+4, true)
}
