package collision

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/TrueOpen/nexus/internal/chaincli"
)

const (
	self  = "trueopen1self"
	other = "trueopen1other"
	node  = "trueopen1worker"
)

// chain is a node that keeps every record and delivers a checkpoint per block.
type chain struct {
	mu      sync.Mutex
	head    uint64
	records []chaincli.WorkerRecord
	fail    error
	from    []uint64
	open    int
	maxOpen int
}

func (c *chain) set(f func()) {
	c.mu.Lock()
	defer c.mu.Unlock()
	f()
}

func (c *chain) FollowWorkerRecords(ctx context.Context, _ string, from uint64, deliver func(chaincli.WorkerRecord)) error {
	c.set(func() { c.from, c.open = append(c.from, from), c.open+1; c.maxOpen = max(c.maxOpen, c.open) })
	defer c.set(func() { c.open-- })
	next := from
	for ctx.Err() == nil {
		c.mu.Lock()
		err, head, records := c.fail, c.head, slices.Clone(c.records)
		c.mu.Unlock()
		if err != nil {
			return err
		}
		if next <= head {
			for _, r := range records {
				if r.Height >= next && r.Height <= head && ctx.Err() == nil {
					deliver(r)
				}
			}
			if ctx.Err() == nil {
				deliver(chaincli.WorkerRecord{Height: head})
			}
			next = head + 1
		}
		select {
		case <-ctx.Done():
		case <-time.After(100 * time.Millisecond):
		}
	}
	return ctx.Err()
}

type env struct {
	*Tracker
	chain *chain
	mu    sync.Mutex
	got   []string
}

// follows is where each follow started, the most streams open at once and those open now.
func (c *chain) follows() (from []uint64, maxOpen, open int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.from), c.maxOpen, c.open
}

// outcomes are the judged rejects so far, "<height> collision" or "<height> reject".
func (e *env) outcomes() []string {
	synctest.Wait()
	e.mu.Lock()
	defer e.mu.Unlock()
	return slices.Clone(e.got)
}

func run(t *testing.T, f func(*testing.T, *env)) {
	synctest.Test(t, func(t *testing.T) {
		e := &env{chain: &chain{head: 1000}}
		e.Tracker = New(Options{Builder: self, WindowBlocks: 10, Records: e.chain, Outcome: func(_ string, height uint64, rejected bool) error {
			e.mu.Lock()
			defer e.mu.Unlock()
			e.got = append(e.got, fmt.Sprintf("%d %s", height, map[bool]string{true: "reject", false: "collision"}[rejected]))
			return nil
		}})
		defer e.Close()
		f(t, e)
	})
}

func (e *env) block(height uint64, records ...chaincli.WorkerRecord) {
	e.chain.set(func() { e.chain.head, e.chain.records = height, append(e.chain.records, records...) })
	time.Sleep(time.Second)
}

func rec(height uint64, task, builder string) chaincli.WorkerRecord {
	return chaincli.WorkerRecord{Height: height, TaskID: task, Builder: builder}
}

func want(t *testing.T, e *env, out ...string) {
	t.Helper()
	if got := e.outcomes(); !reflect.DeepEqual(got, out) {
		t.Fatalf("outcomes = %q, want %q", got, out)
	}
}

func TestAnotherBuildersOrderAccountsForTheReject(t *testing.T) {
	run(t, func(t *testing.T, e *env) { // recorded after the reject
		e.Rejected(node, 1000)
		e.block(1003)
		want(t, e)
		e.block(1004, rec(1004, "a", other))
		want(t, e, "1000 collision")
	})
	run(t, func(t *testing.T, e *env) { // recorded before it, at the edge of the window
		e.chain.records = []chaincli.WorkerRecord{rec(990, "a", other)}
		e.Rejected(node, 1000)
		time.Sleep(time.Second)
		want(t, e, "1000 collision")
	})
}

func TestARejectWithoutAnotherOrderCounts(t *testing.T) {
	run(t, func(t *testing.T, e *env) {
		e.chain.records = []chaincli.WorkerRecord{rec(989, "early", other)}
		e.Rejected(node, 1000)
		e.block(1009)
		want(t, e)
		e.block(1010)
		want(t, e, "1000 reject")
		e.block(1011, rec(1011, "late", other))
		want(t, e, "1000 reject")
	})
}

// Two tickets of this Builder that met at one slot: its own record accounts for nothing.
func TestThisBuildersOwnOrderAccountsForNothing(t *testing.T) {
	run(t, func(t *testing.T, e *env) {
		e.Rejected(node, 1000)
		e.block(1001, rec(1001, "a", self))
		e.block(1010)
		want(t, e, "1000 reject")
	})
}

// One order accounts for one reject, also across two follows of the chain.
func TestOneOrderAccountsForOneReject(t *testing.T) {
	run(t, func(t *testing.T, e *env) {
		e.chain.records = []chaincli.WorkerRecord{rec(999, "a", other)}
		e.Rejected(node, 1000)
		time.Sleep(time.Second)
		want(t, e, "1000 collision")
		e.block(1005)
		e.Rejected(node, 1005)
		e.block(1015)
		want(t, e, "1000 collision", "1005 reject")
	})
	run(t, func(t *testing.T, e *env) {
		e.Rejected(node, 1000)
		e.Rejected(node, 1000)
		e.Rejected(node, 1002)
		e.block(1003, rec(1003, "a", other), rec(1003, "b", other))
		e.block(1012)
		want(t, e, "1000 collision", "1000 collision", "1002 reject")
	})
}

// While the chain cannot be read nothing is counted; once it can, the gap is read and judged.
func TestAnUnreadableChainCountsNothingAndIsCaughtUp(t *testing.T) {
	run(t, func(t *testing.T, e *env) {
		e.chain.set(func() { e.chain.fail = errors.New("down") })
		e.Rejected(node, 1000)
		e.Rejected(node, 1001)
		e.block(1500, rec(1002, "a", other))
		time.Sleep(time.Minute)
		want(t, e)
		e.chain.set(func() { e.chain.fail = nil })
		time.Sleep(time.Minute)
		want(t, e, "1000 collision", "1001 reject")
		if from, _, _ := e.chain.follows(); from[0] != 990 || from[len(from)-1] != 990 {
			t.Fatalf("followed from %v, want the window before the first reject", from)
		}
	})
	run(t, func(t *testing.T, e *env) { // too long
		e.chain.set(func() { e.chain.fail = errors.New("down") })
		e.Rejected(node, 1000)
		time.Sleep(giveUpAfter + time.Minute)
		e.chain.set(func() { e.chain.fail = nil })
		e.block(1500)
		want(t, e)
	})
	run(t, func(t *testing.T, e *env) { // the node pruned the blocks
		e.chain.set(func() { e.chain.fail = fmt.Errorf("x: %w", chaincli.ErrWorkerRecordsGone) })
		e.Rejected(node, 1000)
		time.Sleep(time.Second)
		e.chain.set(func() { e.chain.fail = nil })
		e.block(1500)
		want(t, e)
		if from, _, _ := e.chain.follows(); len(from) != 1 {
			t.Fatalf("followed %d times, want once", len(from))
		}
	})
}

func TestLimits(t *testing.T) {
	run(t, func(t *testing.T, e *env) { // Workers followed
		for i := range maxFollowed + 3 {
			e.Rejected(fmt.Sprintf("%s%d", node, i), 1000)
		}
		time.Sleep(time.Second)
		if _, maxOpen, _ := e.chain.follows(); maxOpen != maxFollowed {
			t.Fatalf("%d streams, want %d", maxOpen, maxFollowed)
		}
		e.block(1010)
		if got := e.outcomes(); len(got) != maxFollowed {
			t.Fatalf("%d rejects judged, want %d and the others not counted", len(got), maxFollowed)
		}
		e.Rejected(node, 1010) // the streams are free again
		e.block(1020)
		got := e.outcomes()
		if _, _, open := e.chain.follows(); len(got) != maxFollowed+1 || open != 0 {
			t.Fatalf("judged %d, %d streams open", len(got), open)
		}
	})
	run(t, func(t *testing.T, e *env) { // rejects of one Worker
		for range maxPending + 5 {
			e.Rejected(node, 1000)
		}
		e.block(1010)
		if got := e.outcomes(); len(got) != maxPending {
			t.Fatalf("%d rejects judged, want %d", len(got), maxPending)
		}
	})
}

func TestForgetsWorkers(t *testing.T) {
	run(t, func(t *testing.T, e *env) {
		e.chain.records = []chaincli.WorkerRecord{rec(999, "a", other)}
		e.Rejected(node, 1000)
		time.Sleep(time.Second)
		e.Rejected("trueopen1second", 1200)
		e.block(1210)
		e.outcomes()
		e.Tracker.mu.Lock()
		defer e.Tracker.mu.Unlock()
		if _, kept := e.workers[node]; kept {
			t.Fatal("a Worker without a reject or a record near is still kept")
		}
	})
}
