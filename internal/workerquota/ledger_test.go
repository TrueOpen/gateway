package workerquota

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"testing"
	"time"

	"github.com/TrueOpen/nexus/internal/preread"
)

type fakeSource struct {
	facts map[string]Facts
	err   error
	calls int
	// onCall runs inside WorkerQuota, before it answers.
	onCall func()
}

func (f *fakeSource) WorkerQuota(_ context.Context, operator string) (Facts, error) {
	f.calls++
	if f.onCall != nil {
		f.onCall()
	}
	if f.err != nil {
		return Facts{}, f.err
	}
	return f.facts[operator], nil
}

type clock struct{ t time.Time }

func (c *clock) now() time.Time      { return c.t }
func (c *clock) add(d time.Duration) { c.t = c.t.Add(d) }
func newClock() *clock               { return &clock{t: time.Unix(1_800_000_000, 0)} }
func enforced(remaining uint64) Facts {
	return Facts{Enforced: true, Quota: 1000, Remaining: remaining, Period: 7}
}
func ledger(src Source, c *clock) *Ledger { return New(src, Options{Refresh: time.Second, Now: c.now}) }

const hold = time.Minute

func TestNoSourceAdmitsEverything(t *testing.T) {
	var l *Ledger
	if d := l.Admit(context.Background(), "w", "o1", 1<<60, hold); !d.OK {
		t.Fatalf("nil ledger refused: %+v", d)
	}
	if d := New(nil, Options{}).Admit(context.Background(), "w", "o1", 1<<60, hold); !d.OK {
		t.Fatalf("ledger without a source refused: %+v", d)
	}
}

func TestQuotaNotEnforcedAdmitsAndReservesNothingThatMatters(t *testing.T) {
	c := newClock()
	l := ledger(&fakeSource{facts: map[string]Facts{"w": {Enforced: false, Remaining: 0}}}, c)
	for i, key := range []string{"o1", "o2", "o3"} {
		if d := l.Admit(context.Background(), "w", key, 500, hold); !d.OK || !d.Known {
			t.Fatalf("order %d refused while the quota is not enforced: %+v", i, d)
		}
	}
}

func TestOrdersOutCountAgainstTheChainFigure(t *testing.T) {
	c := newClock()
	l := ledger(&fakeSource{facts: map[string]Facts{"w": enforced(1000)}}, c)
	ctx := context.Background()
	if d := l.Admit(ctx, "w", "o1", 600, hold); !d.OK {
		t.Fatalf("first order refused: %+v", d)
	}
	d := l.Admit(ctx, "w", "o2", 500, hold)
	if d.OK || d.Reason != ReasonQuota || d.Local != 600 {
		t.Fatalf("second order = %+v, want refused for quota with 600 held", d)
	}
	if d := l.Admit(ctx, "w", "o2", 400, hold); !d.OK {
		t.Fatalf("an order that fits was refused: %+v", d)
	}
	// Another Worker has its own quota.
	l.src.(*fakeSource).facts["v"] = enforced(100)
	if d := l.Admit(ctx, "v", "o3", 100, hold); !d.OK {
		t.Fatalf("other Worker refused: %+v", d)
	}
}

func TestNextCandidateOfAnOrderReplacesItsReservation(t *testing.T) {
	c := newClock()
	src := &fakeSource{facts: map[string]Facts{"a": enforced(500), "b": enforced(500)}}
	l := ledger(src, c)
	ctx := context.Background()
	if d := l.Admit(ctx, "a", "o1", 500, hold); !d.OK {
		t.Fatal(d)
	}
	// The ticket to a was rejected: the walk offers the same order to b.
	if d := l.Admit(ctx, "b", "o1", 500, hold); !d.OK {
		t.Fatal(d)
	}
	if d := l.Admit(ctx, "a", "o2", 500, hold); !d.OK {
		t.Fatalf("a's quota was not returned when the order moved on: %+v", d)
	}
}

func TestReleaseAndHoldDeadlineReturnTheValue(t *testing.T) {
	c := newClock()
	l := ledger(&fakeSource{facts: map[string]Facts{"w": enforced(500)}}, c)
	ctx := context.Background()
	l.Admit(ctx, "w", "o1", 500, hold)
	if d := l.Admit(ctx, "w", "o2", 1, hold); d.OK {
		t.Fatal("quota not held")
	}
	l.Release("o1")
	if d := l.Admit(ctx, "w", "o2", 500, hold); !d.OK {
		t.Fatalf("released value not returned: %+v", d)
	}
	// A reservation nobody releases ends at its hold deadline.
	c.add(hold)
	if d := l.Admit(ctx, "w", "o3", 500, hold); !d.OK {
		t.Fatalf("expired reservation still held: %+v", d)
	}
	// Extend keeps it.
	l.Extend("o3", 10*hold)
	c.add(2 * hold)
	if d := l.Admit(ctx, "w", "o4", 1, hold); d.OK {
		t.Fatal("extended reservation was dropped")
	}
}

func TestRecordedOrderIsCountedOnceAcrossTheRefresh(t *testing.T) {
	c := newClock()
	src := &fakeSource{facts: map[string]Facts{"w": enforced(1000)}}
	l := ledger(src, c)
	ctx := context.Background()
	l.Admit(ctx, "w", "o1", 600, hold)
	l.Settle("o1")
	// Before the chain figure is read again the value is still held here.
	if d := l.Admit(ctx, "w", "o2", 500, hold); d.OK {
		t.Fatal("recorded order was forgotten before the chain figure was read again")
	}
	// The chain now counts it; the next read drops the local copy.
	src.facts["w"] = enforced(400)
	c.add(2 * time.Second)
	d := l.Admit(ctx, "w", "o2", 400, hold)
	if !d.OK || d.Local != 0 {
		t.Fatalf("after the refresh = %+v, want admitted with nothing held locally", d)
	}
}

func TestOrderRecordedDuringAReadWaitsForTheNextRead(t *testing.T) {
	c := newClock()
	src := &fakeSource{facts: map[string]Facts{"w": enforced(1000)}}
	l := ledger(src, c)
	ctx := context.Background()
	l.Admit(ctx, "w", "o1", 600, hold)
	c.add(2 * time.Second)
	// The record lands while the next read is in flight: its answer (still 1000) does not count it.
	src.onCall = func() { c.add(time.Millisecond); l.Settle("o1"); c.add(time.Millisecond) }
	if d := l.Admit(ctx, "w", "o2", 500, hold); d.OK {
		t.Fatalf("an order recorded during the read was dropped although the answer does not count it: %+v", d)
	}
	src.onCall = nil
	src.facts["w"] = enforced(400)
	c.add(2 * time.Second)
	if d := l.Admit(ctx, "w", "o2", 400, hold); !d.OK {
		t.Fatalf("after the following read: %+v", d)
	}
}

func TestPausedWorkerIsOfferedNothing(t *testing.T) {
	c := newClock()
	src := &fakeSource{facts: map[string]Facts{"w": {Enforced: false, Paused: true, PauseReasons: PauseLateSubmission}}}
	l := ledger(src, c)
	d := l.Admit(context.Background(), "w", "o1", 1, hold)
	if d.OK || d.Reason != ReasonPaused {
		t.Fatalf("paused Worker = %+v", d)
	}
	// Resumed on chain: offered again after the refresh.
	src.facts["w"] = Facts{}
	c.add(2 * time.Second)
	if d := l.Admit(context.Background(), "w", "o1", 1, hold); !d.OK {
		t.Fatalf("resumed Worker = %+v", d)
	}
}

func TestUnreadableChainLetsTheOrderThroughAndKeepsAnOlderAnswer(t *testing.T) {
	c := newClock()
	src := &fakeSource{err: errors.New("endpoint unavailable")}
	l := ledger(src, c)
	d := l.Admit(context.Background(), "w", "o1", 1<<40, hold)
	if !d.OK || d.Known {
		t.Fatalf("unreadable chain = %+v, want let through and not known", d)
	}
	// With an older answer the Worker stays paused through a failed read.
	src.err, src.facts = nil, map[string]Facts{"w": {Paused: true, PauseReasons: PauseJailed}}
	c.add(2 * time.Second)
	if d := l.Admit(context.Background(), "w", "o2", 1, hold); d.OK {
		t.Fatal("paused Worker admitted")
	}
	src.err = errors.New("endpoint unavailable")
	c.add(2 * time.Second)
	if d := l.Admit(context.Background(), "w", "o2", 1, hold); d.OK || d.Reason != ReasonPaused {
		t.Fatalf("failed read forgot the pause: %+v", d)
	}
}

func TestOlderChainWithoutTheQueryChangesNothing(t *testing.T) {
	c := newClock()
	src := &fakeSource{err: ErrUnsupported}
	l := New(src, Options{Refresh: time.Second, UnsupportedRetry: time.Minute, Now: c.now})
	for i := 0; i < 5; i++ {
		if d := l.Admit(context.Background(), "w", "o", 1<<40, hold); !d.OK {
			t.Fatalf("refused on a chain without the query: %+v", d)
		}
		c.add(2 * time.Second)
	}
	if src.calls != 1 {
		t.Fatalf("the unsupported query was sent %d times within the retry period, want 1", src.calls)
	}
	c.add(time.Minute)
	l.Admit(context.Background(), "w", "o", 1, hold)
	if src.calls != 2 {
		t.Fatalf("the query was not tried again after the retry period (calls %d)", src.calls)
	}
}

func TestSnapshotShowsChainAndLocalFigures(t *testing.T) {
	c := newClock()
	l := ledger(&fakeSource{facts: map[string]Facts{"w": {Enforced: true, Quota: 1000, ReservedValue: 300, Remaining: 700, Period: 9}}}, c)
	l.Admit(context.Background(), "w", "o1", 200, hold)
	got := l.Snapshot()
	if len(got) != 1 || got[0].Operator != "w" || got[0].LocalReserved != 200 || got[0].Remaining != 700 || got[0].ChainReserved != 300 || got[0].Period != 9 {
		t.Fatalf("snapshot = %+v", got)
	}
}

// A figure read ahead is not used once another order's later read was answered: that answer
// already counts recorded orders whose reservations it dropped here, and the older one does not.
func TestReadAheadDoesNotUndoALaterRead(t *testing.T) {
	now := time.Unix(1000, 0)
	src := &aheadSource{facts: Facts{Enforced: true, Quota: 100, Remaining: 100}}
	l := New(src, Options{Refresh: time.Nanosecond, Now: func() time.Time { return now }})
	if d := l.Admit(context.Background(), "w", "first", 80, time.Hour); !d.OK {
		t.Fatalf("first order: %+v", d)
	}
	now = now.Add(time.Second)
	g := preread.Open(context.Background(), preread.NewLimiter(1))
	defer g.Close()
	l.Preread(g, "w")
	ctx := g.Context(context.Background())
	if r, ok := preread.Take[quotaRead](ctx, prereadKey("w")); !ok || r.Value.facts.Remaining != 100 {
		t.Fatalf("read ahead = %+v, %v", r, ok)
	}
	// The chain records the first order and another order's check reads the new figure.
	now = now.Add(time.Second)
	l.Settle("first")
	src.facts.Remaining = 20
	now = now.Add(time.Second)
	if d := l.Check(context.Background(), "w", "other", 10); !d.OK || d.Local != 0 {
		t.Fatalf("the later read: %+v", d)
	}
	if d := l.Admit(ctx, "w", "second", 80, time.Hour); d.OK || d.Facts.Remaining != 20 {
		t.Fatalf("second order = %+v, want refused at 20 remaining", d)
	}
}

type aheadSource struct{ facts Facts }

func (s *aheadSource) WorkerQuota(context.Context, string) (Facts, error) { return s.facts, nil }

// While the chain does not answer, the last figure is used up to its age limit, in blocks and in
// time; then the Worker is refused, whatever the figure said, until the chain answers again.
func TestLastFigureIsUsedUpToItsAgeLimit(t *testing.T) {
	for name, tc := range map[string]struct {
		step   func(c *clock, head *uint64)
		within int
	}{
		"blocks": {func(_ *clock, head *uint64) { *head++ }, MaxAgeBlocks},
		"time":   {func(c *clock, _ *uint64) { c.add(time.Second) }, 7},
	} {
		for _, facts := range []Facts{enforced(500), {Paused: true, PauseReasons: PauseUnbonding}, {}} {
			c, head := newClock(), uint64(100)
			src := &fakeSource{facts: map[string]Facts{"w": facts}}
			l := New(src, Options{Refresh: time.Nanosecond, MaxAge: 7 * time.Second, Head: func() uint64 { return head }, Now: c.now})
			ctx := context.Background()
			first := l.Check(ctx, "w", "o1", 100)
			if !first.Known || first.OK == facts.Paused {
				t.Fatalf("%s %+v: first answer = %+v", name, facts, first)
			}
			src.err = errors.New("endpoint unavailable")
			for i := 1; i <= tc.within; i++ {
				tc.step(c, &head)
				if d := l.Admit(ctx, "w", "o1", 100, hold); d.OK != first.OK || !d.Known || d.Reason != first.Reason {
					t.Fatalf("%s %+v, step %d = %+v, want the last figure", name, facts, i, d)
				}
			}
			tc.step(c, &head)
			for call, d := range map[string]Decision{"Admit": l.Admit(ctx, "w", "o1", 100, hold), "Check": l.Check(ctx, "w", "o1", 100)} {
				if d.OK || d.Known || d.Reason != ReasonExpired {
					t.Fatalf("%s %+v: %s past the limit = %+v, want %s", name, facts, call, d, ReasonExpired)
				}
			}
			if len(l.res) != 0 {
				t.Fatalf("%s: a refused order still holds quota", name)
			}
			src.err = nil
			if d := l.Admit(ctx, "w", "o1", 100, hold); d.OK != first.OK || !d.Known {
				t.Fatalf("%s: once the chain answers again = %+v", name, d)
			}
		}
	}
}

// A refresh interval above the age limit does not lengthen it.
func TestRefreshIntervalIsBoundByTheAgeLimit(t *testing.T) {
	c, head := newClock(), uint64(100)
	src := &fakeSource{facts: map[string]Facts{"w": enforced(500)}}
	l := New(src, Options{Refresh: time.Hour, Head: func() uint64 { return head }, Now: c.now})
	ctx := context.Background()
	l.Check(ctx, "w", "o1", 1)
	head += MaxAgeBlocks
	if l.Check(ctx, "w", "o1", 1); src.calls != 1 {
		t.Fatalf("reads = %d, want one within the limit", src.calls)
	}
	head++
	if l.Check(ctx, "w", "o1", 1); src.calls != 2 {
		t.Fatalf("reads = %d, want a new one past the limit", src.calls)
	}
}

// "Not supported" is no figure of a Worker: when such a chain cannot be read later, the order is let
// through as if nothing was ever read.
func TestUnsupportedAnswerDoesNotExpire(t *testing.T) {
	c := newClock()
	src := &fakeSource{err: ErrUnsupported}
	l := New(src, Options{Refresh: time.Second, UnsupportedRetry: time.Minute, MaxAge: 5 * time.Second, Now: c.now})
	l.Check(context.Background(), "w", "o1", 1)
	src.err = errors.New("endpoint unavailable")
	c.add(2 * time.Minute)
	if d := l.Check(context.Background(), "w", "o1", 1); !d.OK || d.Known {
		t.Fatalf("decision = %+v, want let through and not known", d)
	}
}

func TestPauseReasonNames(t *testing.T) {
	if got := PauseReasonNames(0); got != nil {
		t.Fatalf("no bit = %q", got)
	}
	want := []string{"late_submission", "unbonding", "jailed", "pending_penalty", "late_faults", "freeze_ending", "stopped_by_worker", "unknown(128)"}
	if got := PauseReasonNames(255); !slices.Equal(got, want) {
		t.Fatalf("every bit = %q, want %q", got, want)
	}
	if got := PauseReasonNames(8 | 64); !slices.Equal(got, []string{"pending_penalty", "stopped_by_worker"}) {
		t.Fatalf("8|64 = %q", got)
	}
}

// A Worker whose freeze limits its open orders gets no order past the limit, the orders out here
// and not yet counted by the chain included. The order in question is not counted against itself.
func TestFreezeLimitCountsTheOrdersOutHere(t *testing.T) {
	c := newClock()
	src := &fakeSource{facts: map[string]Facts{"w": {FreezeCap: 20, FreezeOrders: 18}, "v": {FreezeOrders: 50}}}
	l := ledger(src, c)
	ctx := context.Background()
	for _, key := range []string{"o1", "o2"} {
		if d := l.Admit(ctx, "w", key, 1, hold); !d.OK {
			t.Fatalf("%s below the limit = %+v", key, d)
		}
	}
	for _, d := range []Decision{l.Admit(ctx, "w", "o3", 1, hold), l.Check(ctx, "w", "o3", 1)} {
		if d.OK || d.Reason != ReasonFreezeLimit || d.LocalOrders != 2 {
			t.Fatalf("third order = %+v, want refused with 2 out here", d)
		}
	}
	if d := l.Check(ctx, "w", "o2", 1); !d.OK || d.LocalOrders != 1 {
		t.Fatalf("an order that holds a place = %+v", d)
	}
	if d := l.Admit(ctx, "w", "o2", 1, hold); !d.OK {
		t.Fatalf("an order that holds a place, offered again = %+v", d)
	}
	l.Release("o1")
	if d := l.Admit(ctx, "w", "o3", 1, hold); !d.OK {
		t.Fatalf("after a release = %+v", d)
	}
	if d := l.Admit(ctx, "v", "o4", 1, hold); !d.OK {
		t.Fatalf("a Worker without a limit = %+v", d)
	}
	// The pause comes first: it does not end when an order does.
	src.facts["w"] = Facts{FreezeCap: 20, FreezeOrders: 20, Paused: true, PauseReasons: PauseFreezeEnding}
	c.add(2 * time.Second)
	if d := l.Admit(ctx, "w", "o5", 1, hold); d.OK || d.Reason != ReasonPaused {
		t.Fatalf("a paused Worker at the limit = %+v", d)
	}
}

// After the chain refused a record of a Worker, the figure that let the order through is not used
// again; a failed read keeps it in use.
func TestRefusedRecordHasTheFigureReadAgain(t *testing.T) {
	c := newClock()
	src := &fakeSource{facts: map[string]Facts{"w": {FreezeCap: 20, FreezeOrders: 19}}}
	l := New(src, Options{Refresh: time.Hour, Now: c.now})
	ctx := context.Background()
	if d := l.Admit(ctx, "w", "o1", 1, hold); !d.OK {
		t.Fatalf("before = %+v", d)
	}
	src.facts["w"] = Facts{FreezeCap: 20, FreezeOrders: 20}
	c.add(time.Second)
	l.Release("o1")
	l.Refused("w")
	c.add(time.Second)
	src.err = errors.New("endpoint unavailable")
	if d := l.Admit(ctx, "w", "o1", 1, hold); !d.OK {
		t.Fatalf("while the chain does not answer = %+v", d)
	}
	l.Release("o1")
	src.err = nil
	if d := l.Admit(ctx, "w", "o1", 1, hold); d.OK || d.Reason != ReasonFreezeLimit {
		t.Fatalf("after the refusal = %+v, want the new figure", d)
	}
	calls := src.calls
	if l.Admit(ctx, "w", "o1", 1, hold); src.calls != calls || len(l.refusedAt) != 0 {
		t.Fatalf("the new figure was read again (%d reads, %d refusals kept)", src.calls-calls, len(l.refusedAt))
	}
	var none *Ledger
	none.Refused("w")
}

// A read that began first and is answered last does not undo the newer one: the order that one
// counts is no longer held here.
func TestLateAnswerOfAnEarlierReadIsNotUsed(t *testing.T) {
	c := newClock()
	src := &fakeSource{facts: map[string]Facts{"w": {FreezeCap: 1}}}
	l := ledger(src, c)
	ctx := context.Background()
	if d := l.Admit(ctx, "w", "o1", 1, hold); !d.OK {
		t.Fatalf("first order = %+v", d)
	}
	c.add(2 * time.Second)
	src.onCall = func() { // while the slow read is under way the order is recorded and read
		src.onCall = nil
		c.add(time.Millisecond)
		l.Settle("o1")
		c.add(time.Millisecond)
		src.facts["w"] = Facts{FreezeCap: 1, FreezeOrders: 1}
		if d := l.Check(ctx, "w", "o2", 1); d.OK {
			t.Errorf("newer read = %+v", d)
		}
		src.facts["w"] = Facts{FreezeCap: 1}
		c.add(time.Millisecond)
	}
	if d := l.Admit(ctx, "w", "o2", 1, hold); d.OK || d.Reason != ReasonFreezeLimit {
		t.Fatalf("after the late answer = %+v, want the newer figure", d)
	}
}

// A figure read ahead before the chain refused a record is not used after it.
func TestReadAheadBeforeARefusalIsNotUsed(t *testing.T) {
	c := newClock()
	src := &fakeSource{facts: map[string]Facts{"w": {FreezeCap: 20, FreezeOrders: 19}}}
	l := ledger(src, c)
	g := preread.Open(context.Background(), preread.NewLimiter(1))
	defer g.Close()
	l.Preread(g, "w")
	ctx := g.Context(context.Background())
	if _, ok := preread.Take[quotaRead](ctx, prereadKey("w")); !ok {
		t.Fatal("nothing was read ahead")
	}
	c.add(time.Millisecond)
	l.Refused("w")
	c.add(time.Millisecond)
	src.facts["w"] = Facts{FreezeCap: 20, FreezeOrders: 20}
	if d := l.Admit(ctx, "w", "o1", 1, hold); d.OK || d.Reason != ReasonFreezeLimit {
		t.Fatalf("after the refusal = %+v, want the new figure", d)
	}
}

// limitedLedger holds n Workers at their open order limit, each read once, and one free Worker.
func limitedLedger(t *testing.T, src *fakeSource, c *clock, n int) *Ledger {
	t.Helper()
	src.facts = map[string]Facts{"free": {}}
	l := New(src, Options{Refresh: 2 * time.Second, Now: c.now})
	l.Check(context.Background(), "free", "", 1)
	for i := range n {
		op := fmt.Sprintf("w%02d", i)
		src.facts[op] = Facts{FreezeCap: 20, FreezeOrders: 20}
		l.Check(context.Background(), op, "", 1)
	}
	src.calls = 0
	return l
}

// tick does what RunLimited does each rereadTick, waiting for the read.
func tick(l *Ledger) {
	if op, ok := l.nextReread(); ok {
		l.reread(context.Background(), op)
	}
}

// Room goes by a figure of the last seconds however many blocks passed, gives no bound without one,
// and never reads the chain.
func TestRoomGoesByARecentFigureOnly(t *testing.T) {
	c, head := newClock(), uint64(100)
	src := &fakeSource{facts: map[string]Facts{"w": {FreezeCap: 20, FreezeOrders: 20}, "p": {Paused: true}, "free": {}}}
	l := New(src, Options{Refresh: 2 * time.Second, Now: c.now, Head: func() uint64 { return head }})
	want := func(op string, free uint32, paused bool) {
		t.Helper()
		if f, p := l.Room(op); f != free || p != paused {
			t.Fatalf("room of %s = %d, %v, want %d, %v", op, f, p, free, paused)
		}
	}
	want("w", math.MaxUint32, false) // never read
	for _, op := range []string{"w", "p", "free"} {
		l.Check(context.Background(), op, "", 1)
	}
	src.calls = 0
	c.add(roomMaxAge)
	head += MaxAgeBlocks + 20
	for range 1000 {
		want("w", 0, false)
		want("p", 0, true)
		want("free", math.MaxUint32, false)
	}
	c.add(time.Second)
	for range 1000 {
		want("w", math.MaxUint32, false)
		want("p", math.MaxUint32, false)
	}
	if src.calls != 0 {
		t.Fatalf("Room read the chain %d times", src.calls)
	}
}

// The figure of a limited Worker is kept recent, one of a Worker without a limit is not read, and
// the reads end when the limit is lifted.
func TestLimitedWorkersAreReadAgain(t *testing.T) {
	c, src := newClock(), &fakeSource{}
	l := limitedLedger(t, src, c, 1)
	for range 120 { // a minute
		c.add(rereadTick)
		tick(l)
		if free, _ := l.Room("w00"); free != 0 {
			t.Fatalf("room %d while the limit stands", free)
		}
	}
	if src.calls != int(time.Minute/rereadEvery) {
		t.Fatalf("%d reads in a minute", src.calls)
	}
	src.facts["w00"] = Facts{}
	for range int(rereadEvery / rereadTick) {
		c.add(rereadTick)
		tick(l)
	}
	if free, _ := l.Room("w00"); free != math.MaxUint32 {
		t.Fatalf("room %d after the limit was lifted", free)
	}
	src.calls = 0
	for range 120 {
		c.add(rereadTick)
		tick(l)
	}
	if src.calls != 0 || len(l.rereads) != 0 {
		t.Fatalf("%d reads, %d states without a limited Worker", src.calls, len(l.rereads))
	}
}

// A chain that answers with errors at once is asked again after 2, 4, 8, 16, then every 30 seconds,
// however often the free slots are counted meanwhile.
func TestFailedRereadsBackOff(t *testing.T) {
	c, src := newClock(), &fakeSource{}
	l := limitedLedger(t, src, c, 1)
	src.err = errors.New("behind")
	begin := c.t
	var at []time.Duration
	for range 240 { // two minutes
		c.add(rereadTick)
		for range 50 {
			l.Room("w00")
		}
		n := src.calls
		if tick(l); src.calls != n {
			at = append(at, c.t.Sub(begin))
		}
	}
	want := []time.Duration{4 * time.Second, 6 * time.Second, 10 * time.Second, 18 * time.Second, 34 * time.Second, 64 * time.Second, 94 * time.Second}
	if !slices.Equal(at, want) {
		t.Fatalf("reads at %v, want %v", at, want)
	}
	src.err = nil
	c.add(rereadRetryMax)
	if tick(l); l.rereads["w00"].failed != 0 {
		t.Fatal("the wait stays long after an answer")
	}
}

// However many Workers are limited, one read starts per tick, the oldest figure first, and no more
// than rereadMax wait for an answer.
func TestRereadsAreBoundedOverAllWorkers(t *testing.T) {
	c, src := newClock(), &fakeSource{}
	l := limitedLedger(t, src, c, 50)
	c.add(rereadEvery)
	seen := map[string]bool{}
	for range 50 {
		c.add(rereadTick)
		op, ok := l.nextReread()
		if !ok || seen[op] {
			t.Fatalf("next %q, %v after %d Workers", op, ok, len(seen))
		}
		seen[op] = true
		l.reread(context.Background(), op)
	}
	if src.calls != 50 {
		t.Fatalf("%d reads in 50 ticks", src.calls)
	}
	c.add(rereadEvery)
	for i := range rereadMax + 3 {
		if _, ok := l.nextReread(); ok != (i < rereadMax) {
			t.Fatalf("read %d started: %v", i, ok)
		}
	}
}

func TestRunLimitedReadsAndEnds(t *testing.T) {
	c, src := newClock(), &fakeSource{}
	l := limitedLedger(t, src, c, 1)
	read := make(chan struct{}, 8)
	src.onCall = func() { read <- struct{}{} }
	c.add(rereadEvery)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() { l.RunLimited(ctx); close(done) }()
	for _, ch := range []chan struct{}{read, done} {
		select {
		case <-ch:
		case <-time.After(5 * time.Second):
			t.Fatal("RunLimited does not read or does not end")
		}
		cancel()
	}
}
