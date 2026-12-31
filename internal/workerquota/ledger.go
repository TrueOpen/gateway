// Package workerquota keeps this Builder's view of each Worker's order quota and pause state.
//
// The chain is the source of truth: Hub keeps, per Worker and settlement period, a quota derived
// from the Worker's bond and the value already reserved by recorded orders, and refuses to record a
// dispatch that does not fit. A Builder that offered such an order anyway would only learn at
// record time that it cannot be recorded, after the Worker accepted it. The ledger avoids that: it
// reads the chain's figure, subtracts the value of the orders this Builder has out for the Worker
// and not yet recorded, and tells the dispatcher whether one more order fits. It also carries the
// chain's pause flag: a paused Worker is offered nothing, whatever the reason.
//
// While the pay of a Worker is frozen or under review, the chain records only a limited number of
// open orders for it (freeze_inflight_cap). The orders out here count towards that number too.
//
// A reservation is held per order, not per ticket: an order has one ticket out at a time, so
// admitting the order's next candidate replaces the reservation of the previous one. Every
// reservation also ends by itself at its hold deadline, so a path that forgets to release cannot
// leak quota. After a restart the ledger starts without reservations; the chain still refuses a
// record that does not fit, so the worst case is one order per Worker that fails at record time.
//
// The chain's figure is used for a bounded time. While it cannot be read again the last one stands
// in, but only up to MaxAgeBlocks blocks; after that the Worker is offered nothing until the chain
// answers.
//
// A chain without the quota query (an older node), or one that reports the quota as not enforced,
// gives every Worker an unlimited quota: the ledger then changes nothing.
package workerquota

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"sync"
	"time"

	"github.com/TrueOpen/nexus/internal/preread"
)

// ErrUnsupported is the Source's answer on a chain that does not serve the Worker quota query.
var ErrUnsupported = errors.New("worker quota query is not supported by the chain")

// MaxAgeBlocks is how many blocks old a Worker's quota or bond may be when an order is offered on it.
const MaxAgeBlocks = 10

// Pause reason bits of hub.v1.ServiceBondState.pause_reasons.
const (
	PauseLateSubmission uint32 = 1
	PauseUnbonding      uint32 = 2
	PauseJailed         uint32 = 4
	// PausePendingPenalty: a penalty waits for its execution.
	PausePendingPenalty uint32 = 8
	// PauseLateFaults: paused after faults of being late.
	PauseLateFaults uint32 = 16
	// PauseFreezeEnding: the pay of the Worker is frozen and the end of the freeze is near.
	PauseFreezeEnding uint32 = 32
	// PauseByWorker: stopped by the Worker itself.
	PauseByWorker uint32 = 64
)

// PauseReasonNames spells the pause bits, in bit order; a bit without a name is given as its number.
func PauseReasonNames(bits uint32) []string {
	var out []string
	for _, r := range []struct {
		bit  uint32
		name string
	}{
		{PauseLateSubmission, "late_submission"}, {PauseUnbonding, "unbonding"}, {PauseJailed, "jailed"},
		{PausePendingPenalty, "pending_penalty"}, {PauseLateFaults, "late_faults"},
		{PauseFreezeEnding, "freeze_ending"}, {PauseByWorker, "stopped_by_worker"},
	} {
		if bits&r.bit != 0 {
			out = append(out, r.name)
			bits &^= r.bit
		}
	}
	if bits != 0 {
		out = append(out, fmt.Sprintf("unknown(%d)", bits))
	}
	return out
}

// Facts is the chain's answer for one Worker (hub.v1.Query/WorkerQuota).
type Facts struct {
	Period        uint64
	Quota         uint64
	ReservedValue uint64
	SettledValue  uint64
	Remaining     uint64
	// Enforced is false while the network has not switched the quota on; Remaining then means nothing.
	Enforced     bool
	Paused       bool
	PauseReasons uint32
	// FreezeCap is freeze_inflight_cap while the pay of the Worker is frozen or under review, and
	// FreezeOrders the open orders the chain counts towards it. 0 is no such limit, or one that
	// could not be read.
	FreezeCap    uint32
	FreezeOrders uint32
}

// Source reads a Worker's quota from the chain.
type Source interface {
	WorkerQuota(ctx context.Context, operator string) (Facts, error)
}

// Reasons a Worker is not offered an order.
const (
	ReasonNone   = ""
	ReasonPaused = "paused"
	ReasonQuota  = "quota"
	// ReasonFreezeLimit: the Worker has all the open orders it may have during its freeze or review.
	ReasonFreezeLimit = "freeze_limit"
	// ReasonExpired: the last figure is older than the limit and the chain does not answer.
	ReasonExpired = "expired"
)

// Decision is the answer to "may this order be offered to this Worker now".
type Decision struct {
	OK     bool
	Reason string
	// Known is false when the chain's figure could not be read: the order is let through when there
	// never was one, and refused (ReasonExpired) when the last one is too old.
	Known bool
	Facts Facts
	// Local is the value this Builder has out for the Worker, this order excluded; LocalOrders is
	// the number of those orders.
	Local       uint64
	LocalOrders uint64
}

// Options tune the ledger.
type Options struct {
	// Refresh is how long a chain answer is used before it is read again.
	Refresh time.Duration
	// UnsupportedRetry is how long an ErrUnsupported answer is remembered.
	UnsupportedRetry time.Duration
	// MaxAge is how long a chain answer may be used in all, also while the chain cannot be read; 0
	// sets no limit in time.
	MaxAge time.Duration
	// Head is the latest chain height seen, 0 before any: an answer is not used past MaxAgeBlocks
	// blocks. nil sets no limit in blocks.
	Head func() uint64
	// Now is the clock; nil is time.Now.
	Now func() time.Time
}

type reservation struct {
	operator string
	value    uint64
	until    time.Time
	// settledAt is set once the chain recorded the order: the reservation is then dropped by the
	// first chain answer read after that moment, which already counts the order.
	settledAt time.Time
}

type cached struct {
	facts Facts
	at    time.Time
	known bool
	// start and height are the moment and the chain height at which the read began.
	start  time.Time
	height uint64
	// unsupported marks an ErrUnsupported answer, which is no figure of the Worker.
	unsupported bool
}

// Ledger is safe for concurrent use.
type Ledger struct {
	src  Source
	opts Options

	mu               sync.Mutex
	facts            map[string]cached
	res              map[string]*reservation // by order key
	unsupportedUntil time.Time
	// refusedAt is when the chain last refused a record of a Worker. A figure read before that is
	// read again; see Refused.
	refusedAt map[string]time.Time
	// rereads is the state of the background reads of the Workers a figure limits; see RunLimited.
	rereads map[string]*reread
	// reading is the number of those reads under way.
	reading int
}

// New returns a ledger reading from src. A nil src yields a ledger that admits everything.
func New(src Source, opts Options) *Ledger {
	if opts.Refresh <= 0 {
		opts.Refresh = 2 * time.Second
	}
	if opts.UnsupportedRetry <= 0 {
		opts.UnsupportedRetry = 5 * time.Minute
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.Head == nil {
		opts.Head = func() uint64 { return 0 }
	}
	return &Ledger{src: src, opts: opts, facts: map[string]cached{}, res: map[string]*reservation{}, refusedAt: map[string]time.Time{}, rereads: map[string]*reread{}}
}

// Admit decides whether the order orderKey of value may be offered to operator and, when it may,
// holds value for the Worker until hold from now (or until Release / Settle). A reservation the
// order held for another candidate is released first. An unreadable chain lets the order through
// (Known false): the chain refuses the record if it does not fit. A Worker whose last figure is too
// old is refused until the chain answers.
func (l *Ledger) Admit(ctx context.Context, operator, orderKey string, value uint64, hold time.Duration) Decision {
	if l == nil || l.src == nil {
		return Decision{OK: true}
	}
	now := l.opts.Now()
	facts, known, expired := l.read(ctx, operator, now)

	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.res, orderKey)
	l.expireLocked(now)
	d := Decision{Known: known, Facts: facts}
	d.Local, d.LocalOrders = l.localLocked(operator)
	if expired {
		d.Reason = ReasonExpired
		return d
	}
	if !known {
		d.OK = true
		l.res[orderKey] = &reservation{operator: operator, value: value, until: now.Add(hold)}
		return d
	}
	if d.Reason = d.refusal(value); d.Reason != ReasonNone {
		return d
	}
	d.OK = true
	l.res[orderKey] = &reservation{operator: operator, value: value, until: now.Add(hold)}
	return d
}

// refusal is why the chain's figure and the orders out here leave no room for an order of value.
func (d Decision) refusal(value uint64) string {
	switch f := d.Facts; {
	case f.Paused:
		return ReasonPaused
	case f.FreezeCap != 0 && uint64(f.FreezeOrders)+d.LocalOrders >= uint64(f.FreezeCap):
		return ReasonFreezeLimit
	case f.Enforced && value > f.Remaining-min(d.Local, f.Remaining):
		return ReasonQuota
	}
	return ReasonNone
}

// Check evaluates the same chain quota and pause state as Admit without modifying any local
// reservation. Used under stakeless admission to partition bonded candidates into pass 1 (quota
// remaining) and pass 2 (quota exhausted) when opening a dispatch round.
func (l *Ledger) Check(ctx context.Context, operator, orderKey string, value uint64) Decision {
	if l == nil || l.src == nil {
		return Decision{OK: true}
	}
	now := l.opts.Now()
	facts, known, expired := l.read(ctx, operator, now)

	l.mu.Lock()
	defer l.mu.Unlock()
	l.expireLocked(now)
	d := Decision{Known: known, Facts: facts}
	d.Local, d.LocalOrders = l.localLocked(operator)
	if r, ok := l.res[orderKey]; ok && r.operator == operator && r.value <= d.Local {
		d.Local -= r.value
		d.LocalOrders--
	}
	if expired {
		d.Reason = ReasonExpired
		return d
	}
	if !known {
		d.OK = true
		return d
	}
	if d.Reason = d.refusal(value); d.Reason != ReasonNone {
		return d
	}
	d.OK = true
	return d
}

const (
	// roomMaxAge is how old a figure Room goes by may be. It is longer than the limit of Admit: the
	// background reads come only every few seconds.
	roomMaxAge = 10 * time.Second

	// rereadTick is the least time between two background reads, over all Workers: at most two a
	// second. rereadMax bounds the reads under way, for a chain node that answers slowly.
	rereadTick = 500 * time.Millisecond
	rereadMax  = 2
	// rereadEvery is how old the figure of a limited Worker gets before it is read again.
	rereadEvery = 4 * time.Second
	// A failed read is tried again after rereadRetry, then after twice as long each time up to
	// rereadRetryMax.
	rereadRetry    = 2 * time.Second
	rereadRetryMax = 30 * time.Second
	rereadTimeout  = 5 * time.Second
)

// reread is the state of the background reads of one Worker.
type reread struct {
	running bool
	failed  uint
	next    time.Time // not before this
}

// Room is how many more orders operator can be offered as far as the last figure held here tells:
// 0 while the chain pauses it, what is left of its open orders during a freeze or review, and no
// bound otherwise. It never reads the chain nor causes a read, however often it is asked: it counts
// the free slots of a new order and of the public statistics. Without a recent figure there is no
// bound: the walk reads one before it offers the order. RunLimited keeps the figures recent.
func (l *Ledger) Room(operator string) (free uint32, paused bool) {
	if l == nil || l.src == nil {
		return math.MaxUint32, false
	}
	now := l.opts.Now()
	l.mu.Lock()
	defer l.mu.Unlock()
	c := l.facts[operator]
	if !l.limitsLocked(c, now) || now.Sub(c.at) > roomMaxAge {
		return math.MaxUint32, false
	}
	if c.facts.Paused {
		return 0, true
	}
	l.expireLocked(now)
	_, local := l.localLocked(operator)
	used := min(uint64(c.facts.FreezeOrders)+local, uint64(c.facts.FreezeCap))
	return c.facts.FreezeCap - uint32(used), false
}

// limitsLocked reports whether the figure c, of whatever age, limits the orders of its Worker.
func (l *Ledger) limitsLocked(c cached, now time.Time) bool {
	return c.known && !c.unsupported && !now.Before(l.unsupportedUntil) && (c.facts.Paused || c.facts.FreezeCap != 0)
}

// RunLimited reads the figures of the limited Workers again until ctx ends, so a Worker counts again
// soon after the chain lifts its limit, even when no order reaches it meanwhile. With more limited
// Workers than the rate covers within roomMaxAge, Room gives the rest no bound part of the time.
func (l *Ledger) RunLimited(ctx context.Context) {
	if l == nil || l.src == nil {
		return
	}
	ticker := time.NewTicker(rereadTick)
	defer ticker.Stop()
	var wg sync.WaitGroup
	defer wg.Wait()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if operator, ok := l.nextReread(); ok {
				wg.Add(1)
				go func() {
					defer wg.Done()
					l.reread(ctx, operator)
				}()
			}
		}
	}
}

// nextReread takes the limited Worker whose figure is the oldest of those due to be read again.
func (l *Ledger) nextReread() (operator string, ok bool) {
	now := l.opts.Now()
	l.mu.Lock()
	defer l.mu.Unlock()
	for op := range l.rereads {
		if !l.rereads[op].running && !l.limitsLocked(l.facts[op], now) {
			delete(l.rereads, op)
		}
	}
	if l.reading >= rereadMax {
		return "", false
	}
	var oldest time.Time
	for op, c := range l.facts {
		if !l.limitsLocked(c, now) || now.Sub(c.at) < rereadEvery || ok && !c.at.Before(oldest) {
			continue
		}
		if r := l.rereads[op]; r != nil && (r.running || now.Before(r.next)) {
			continue
		}
		operator, oldest, ok = op, c.at, true
	}
	if !ok {
		return "", false
	}
	if l.rereads[operator] == nil {
		l.rereads[operator] = &reread{}
	}
	l.rereads[operator].running = true
	l.reading++
	return operator, true
}

func (l *Ledger) reread(ctx context.Context, operator string) {
	ctx, cancel := context.WithTimeout(ctx, rereadTimeout)
	defer cancel()
	l.mu.Lock()
	before := l.facts[operator].at
	l.mu.Unlock()
	l.read(ctx, operator, l.opts.Now())
	l.mu.Lock()
	defer l.mu.Unlock()
	l.reading--
	r := l.rereads[operator]
	r.running = false
	if l.facts[operator].at.After(before) {
		r.failed, r.next = 0, time.Time{}
		return
	}
	r.next = l.opts.Now().Add(min(rereadRetry<<min(r.failed, 8), rereadRetryMax))
	r.failed++
}

// Extend keeps the order's reservation until hold from now: the Worker accepted and the dispatch
// entry is on its way to the chain.
func (l *Ledger) Extend(orderKey string, hold time.Duration) {
	if l == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if r, ok := l.res[orderKey]; ok {
		r.until = l.opts.Now().Add(hold)
	}
}

// Release drops the order's reservation: its ticket was rejected, timed out or voided, or the
// order failed.
func (l *Ledger) Release(orderKey string) {
	if l == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.res, orderKey)
}

// Refused notes that the chain refused a record of operator: its figure is read again before the
// next offer. Without that the order, sent again, could be offered on the figure that led to the
// refusal. When the chain does not answer, the earlier figure stays in use as for every read.
func (l *Ledger) Refused(operator string) {
	if l == nil || l.src == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.refusedAt[operator] = l.opts.Now()
}

// Settle marks the order as recorded on chain. Its value stays reserved here until the chain's
// figure is read again, which then includes it; counting it in both places at once is avoided,
// and so is a gap in which neither counts it.
func (l *Ledger) Settle(orderKey string) {
	if l == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if r, ok := l.res[orderKey]; ok && r.settledAt.IsZero() {
		r.settledAt = l.opts.Now()
	}
}

// Reconcile updates the local pre-reserved value of an active reservation for orderKey. While the
// order is still unrecorded on chain (r.settledAt.IsZero()) or ratchetOnly is true (mid-stream
// progress), the held value only increases so pre-record receipts cannot shrink local quota before
// chain admission; once recorded (Settle called) and ratchetOnly is false, it reconciles to value.
func (l *Ledger) Reconcile(orderKey string, value uint64, ratchetOnly bool) {
	if l == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	r, ok := l.res[orderKey]
	if !ok {
		return
	}
	if (ratchetOnly || r.settledAt.IsZero()) && value <= r.value {
		return
	}
	r.value = value
}

// View is one Worker's state for the public statistics.
type View struct {
	Operator      string `json:"operator"`
	Enforced      bool   `json:"enforced"`
	Period        uint64 `json:"period"`
	Quota         uint64 `json:"quota"`
	ChainReserved uint64 `json:"chain_reserved"`
	Remaining     uint64 `json:"remaining"`
	LocalReserved uint64 `json:"local_reserved"`
	FreezeCap     uint32 `json:"freeze_cap"`
	FreezeOrders  uint32 `json:"freeze_orders"`
	Paused        bool   `json:"paused"`
	PauseReasons  uint32 `json:"pause_reasons"`
	AgeMs         int64  `json:"age_ms"`
}

// Snapshot lists the Workers whose chain figure is held, by operator address.
func (l *Ledger) Snapshot() []View {
	if l == nil {
		return nil
	}
	now := l.opts.Now()
	l.mu.Lock()
	defer l.mu.Unlock()
	l.expireLocked(now)
	out := make([]View, 0, len(l.facts))
	for op, c := range l.facts {
		if !c.known {
			continue
		}
		local, _ := l.localLocked(op)
		out = append(out, View{Operator: op, Enforced: c.facts.Enforced, Period: c.facts.Period, Quota: c.facts.Quota,
			ChainReserved: c.facts.ReservedValue, Remaining: c.facts.Remaining, LocalReserved: local,
			FreezeCap: c.facts.FreezeCap, FreezeOrders: c.facts.FreezeOrders,
			Paused: c.facts.Paused, PauseReasons: c.facts.PauseReasons, AgeMs: now.Sub(c.at).Milliseconds()})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Operator < out[j].Operator })
	return out
}

// usable reports whether c may still be used at now and height.
func (l *Ledger) usable(c cached, now time.Time, height uint64) bool {
	return (l.opts.MaxAge <= 0 || now.Sub(c.start) <= l.opts.MaxAge) &&
		(c.height == 0 || height <= c.height || height-c.height <= MaxAgeBlocks)
}

// freshLocked reports whether the figure c of operator is used without reading the chain again.
func (l *Ledger) freshLocked(operator string, c cached, now time.Time, height uint64) bool {
	refused, ok := l.refusedAt[operator]
	return now.Sub(c.at) < l.opts.Refresh && l.usable(c, now, height) && !(ok && !c.start.After(refused))
}

// read returns the chain's figure for operator, from the cache while it is fresh. expired is set
// when the chain does not answer and the last figure is too old to be used.
func (l *Ledger) read(ctx context.Context, operator string, now time.Time) (facts Facts, known, expired bool) {
	height := l.opts.Head()
	l.mu.Lock()
	if now.Before(l.unsupportedUntil) {
		l.mu.Unlock()
		return Facts{}, true, false // not enforced: an older chain
	}
	if c, ok := l.facts[operator]; ok && l.freshLocked(operator, c, now, height) {
		l.mu.Unlock()
		return c.facts, c.known, false
	}
	l.mu.Unlock()

	var err error
	var start, at time.Time
	ahead, ok := preread.Take[quotaRead](ctx, prereadKey(operator))
	if ok {
		// One started before the chain refused a record of the Worker may not count that order.
		l.mu.Lock()
		refused, any := l.refusedAt[operator]
		ok = !any || ahead.Value.start.After(refused)
		l.mu.Unlock()
	}
	if ok {
		facts, err, start, at = ahead.Value.facts, ahead.Err, ahead.Value.start, ahead.Value.at
		height = ahead.Value.height
	} else {
		start = l.opts.Now()
		facts, err = l.src.WorkerQuota(ctx, operator)
		at = l.opts.Now()
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if c, ok := l.facts[operator]; ok && c.known && err == nil && c.start.After(start) {
		// Another order's read began after this one. The reservations it already counts may be
		// gone, so the older figure must not be used, nor replace it, whichever was answered first.
		return c.facts, true, false
	}
	switch {
	case errors.Is(err, ErrUnsupported):
		l.unsupportedUntil = at.Add(l.opts.UnsupportedRetry)
		l.facts[operator] = cached{at: at, known: true, start: start, height: height, unsupported: true}
		return Facts{}, true, false
	case err != nil:
		// Keep an older answer rather than none: a paused Worker stays paused through a failed read.
		// Past its age limit it is not used, and the Worker is offered nothing.
		c, ok := l.facts[operator]
		if !ok || !c.known || c.unsupported {
			return Facts{}, false, false
		}
		if !l.usable(c, l.opts.Now(), l.opts.Head()) {
			return Facts{}, false, true
		}
		return c.facts, true, false
	}
	l.facts[operator] = cached{facts: facts, at: at, known: true, start: start, height: height}
	if start.After(l.refusedAt[operator]) {
		delete(l.refusedAt, operator)
	}
	// Orders the chain recorded before this read began are counted by its answer; one recorded
	// while the read was in flight may not be, and waits for the next read.
	for key, r := range l.res {
		if r.operator == operator && !r.settledAt.IsZero() && !r.settledAt.After(start) {
			delete(l.res, key)
		}
	}
	return facts, true, false
}

// quotaRead is a chain figure read ahead, with when it was started and answered.
type quotaRead struct {
	facts     Facts
	start, at time.Time
	height    uint64
}

func prereadKey(operator string) string { return "worker-quota/" + operator }

// Preread starts, in g, the chain read that Admit or Check of operator needs now; none while the
// figure is cached.
func (l *Ledger) Preread(g *preread.Group, operator string) {
	if l == nil || l.src == nil {
		return
	}
	now, height := l.opts.Now(), l.opts.Head()
	l.mu.Lock()
	c, ok := l.facts[operator]
	fresh := now.Before(l.unsupportedUntil) || ok && l.freshLocked(operator, c, now, height)
	l.mu.Unlock()
	if fresh {
		return
	}
	preread.Start(g, prereadKey(operator), func(ctx context.Context) (quotaRead, error) {
		start := l.opts.Now()
		facts, err := l.src.WorkerQuota(ctx, operator)
		return quotaRead{facts: facts, start: start, at: l.opts.Now(), height: height}, err
	})
}

func (l *Ledger) expireLocked(now time.Time) {
	for key, r := range l.res {
		if !now.Before(r.until) {
			delete(l.res, key)
		}
	}
}

// localLocked is the value held here for operator and not yet counted by the chain's figure, and
// the number of its orders.
func (l *Ledger) localLocked(operator string) (value, orders uint64) {
	for _, r := range l.res {
		if r.operator != operator {
			continue
		}
		orders++
		if value+r.value < value {
			value = ^uint64(0)
			continue
		}
		value += r.value
	}
	return value, orders
}
