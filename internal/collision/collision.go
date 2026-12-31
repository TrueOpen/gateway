// Package collision tells a Worker that refused a ticket because another Builder had just filled its
// slot from one that refuses work it has room for.
//
// Builders do not see each other's tickets. A Worker with one free slot offers it to all of them, two
// send it an order at the same moment, and it can only take one: the other Builder gets a NO_CAPACITY
// reject while the Worker's handraise still shows a free slot. Counted as a reject, a few of these
// suspend an honest Worker for its reject rate.
//
// The Worker's word is not enough to tell the two apart, so the chain decides, by the rule of the
// chain's own reject counter (hub collision_window_blocks): a NO_CAPACITY reject is a collision only
// if the chain recorded a dispatch of another Builder to the same Worker close to it, and one such
// record accounts for one reject. To have a reject left out a Worker must really have taken an order.
//
//   - This Builder's own dispatches never account for a reject: its slot book already counts them.
//   - A record counts whatever became of the order. The slot was taken when the order was recorded;
//     an order that then failed is charged by its own rules.
//   - A reject that cannot be judged, because the chain could not be read or too many are waiting, is
//     not counted at all. The Worker cannot cause that, and it must not suspend it.
//
// A judgement needs the chain past the window, so a reject counts up to a window later than it came.
// The chain is only followed for a Worker while a reject of it waits.
package collision

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/TrueOpen/nexus/internal/chaincli"
	"github.com/TrueOpen/nexus/internal/opsmetrics"
)

const (
	// maxFollowed bounds the Workers followed at the same time: each is one stream on the chain node.
	maxFollowed = 8
	// maxPending bounds the rejects of one Worker that wait. It is above the samples a suspension
	// needs, so a Worker that refuses everything is still suspended.
	maxPending = 64
	// followFor bounds one stream, so a stream that went silent is opened again.
	followFor = 5 * time.Minute
	// giveUpAfter is how long a reject waits for a chain that cannot be read.
	giveUpAfter = 30 * time.Minute

	minBackoff = time.Second
	maxBackoff = 30 * time.Second
)

// Options configures a Tracker.
type Options struct {
	// Builder is this Builder's operator address.
	Builder string
	// WindowBlocks is how far apart a reject and a record may be, either way.
	WindowBlocks uint64
	Records      chaincli.WorkerRecordFollower
	// Outcome takes a judged reject: rejected is false for a collision.
	Outcome func(operator string, height uint64, rejected bool) error
	Metrics *opsmetrics.Registry
	Log     *slog.Logger
	// Now is nil for the system clock.
	Now func() time.Time
}

type reject struct {
	height uint64
	at     time.Time
}

type record struct {
	height uint64
	used   bool
}

// worker is what is known of one Worker. pending is in height order: rejects arrive at the chain
// head, which never goes back.
type worker struct {
	pending  []reject
	records  map[string]*record // task_id -> dispatch of another Builder
	followed bool
}

type verdict struct {
	height   uint64
	rejected bool
}

// Tracker holds the NO_CAPACITY rejects not judged yet.
type Tracker struct {
	opts   Options
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
	// opening is held while a stream replays the blocks before now: the chain node serves few
	// replays at a time, and this Builder's own streams need them after a reconnect.
	opening chan struct{}
	backoff time.Duration

	mu       sync.Mutex
	closed   bool
	workers  map[string]*worker
	followed int
}

// New returns a Tracker; Close ends it.
func New(opts Options) *Tracker {
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.Log == nil {
		opts.Log = slog.Default()
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Tracker{opts: opts, ctx: ctx, cancel: cancel, opening: make(chan struct{}, 1), backoff: minBackoff, workers: map[string]*worker{}}
}

// Close stops following the chain. Rejects still waiting are not counted.
func (t *Tracker) Close() {
	t.mu.Lock()
	t.closed = true
	t.mu.Unlock()
	t.cancel()
	t.wg.Wait()
}

// Rejected takes a NO_CAPACITY reject operator answered with at chain height, while this Builder
// took it to have a free slot. It returns at once; the judgement goes to Options.Outcome.
func (t *Tracker) Rejected(operator string, height uint64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return
	}
	t.forgetLocked(height)
	w := t.workers[operator]
	if w == nil {
		w = &worker{records: map[string]*record{}}
		t.workers[operator] = w
	}
	if len(w.pending) >= maxPending || !w.followed && t.followed >= maxFollowed {
		t.opts.Metrics.Inc(opsmetrics.CounterRejectCollisions, "over_limit")
		t.opts.Log.Warn("reject not counted: too many wait for the chain", "operator", operator, "height", height,
			"waiting", len(w.pending), "workers_followed", t.followed)
		return
	}
	w.pending = append(w.pending, reject{height: height, at: t.opts.Now()})
	if w.followed {
		return
	}
	w.followed = true
	t.followed++
	t.wg.Add(1)
	go t.follow(operator, w)
}

// forgetLocked drops the records no reject at height or later, and none that waits, can be near.
func (t *Tracker) forgetLocked(height uint64) {
	for operator, w := range t.workers {
		oldest := height
		if len(w.pending) > 0 {
			oldest = min(oldest, w.pending[0].height)
		}
		for id, r := range w.records {
			if r.height+t.opts.WindowBlocks < oldest {
				delete(w.records, id)
			}
		}
		if !w.followed && len(w.records) == 0 {
			delete(t.workers, operator)
		}
	}
}

// follow reads the records of operator until no reject of it waits.
func (t *Tracker) follow(operator string, w *worker) {
	defer t.wg.Done()
	backoff := t.backoff
	for {
		t.mu.Lock()
		if len(w.pending) == 0 || t.ctx.Err() != nil {
			w.followed = false
			t.followed--
			t.mu.Unlock()
			return
		}
		from := uint64(1)
		if first := w.pending[0].height; first > t.opts.WindowBlocks {
			from = first - t.opts.WindowBlocks
		}
		t.mu.Unlock()

		read, err := t.read(operator, w, from)
		if t.ctx.Err() != nil {
			continue
		}
		waiting := t.expire(operator, w, errors.Is(err, chaincli.ErrWorkerRecordsGone))
		if waiting == 0 {
			continue
		}
		if read {
			backoff = t.backoff
		}
		t.opts.Log.Warn("rejects wait: the chain's records of the Worker cannot be read", "operator", operator, "waiting", waiting, "retry_in", backoff, "err", err)
		select {
		case <-t.ctx.Done():
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, maxBackoff)
	}
}

// read follows one stream from height from until no reject waits or it breaks; read tells whether it
// delivered anything.
func (t *Tracker) read(operator string, w *worker, from uint64) (read bool, err error) {
	ctx, cancel := context.WithTimeout(t.ctx, followFor)
	defer cancel()
	select {
	case t.opening <- struct{}{}:
	case <-ctx.Done():
		return false, ctx.Err()
	}
	opened := sync.OnceFunc(func() { <-t.opening })
	defer opened()
	err = t.opts.Records.FollowWorkerRecords(ctx, operator, from, func(r chaincli.WorkerRecord) {
		read = true
		if r.TaskID == "" {
			opened() // the replay ends with the first checkpoint
		}
		if t.take(operator, w, r) == 0 {
			cancel()
		}
	})
	return read, err
}

// take applies one item of the stream and returns how many rejects still wait.
func (t *Tracker) take(operator string, w *worker, r chaincli.WorkerRecord) int {
	t.mu.Lock()
	complete := r.Height // every record up to here is known
	if r.TaskID != "" {
		complete--
		if w.records[r.TaskID] == nil && r.Builder != t.opts.Builder {
			w.records[r.TaskID] = &record{height: r.Height}
		}
	}
	var out []verdict
	kept := w.pending[:0]
	for _, p := range w.pending {
		if m := w.match(p.height, t.opts.WindowBlocks); m != nil {
			m.used = true
			out = append(out, verdict{height: p.height})
		} else if complete >= p.height+t.opts.WindowBlocks {
			out = append(out, verdict{height: p.height, rejected: true})
		} else {
			kept = append(kept, p)
		}
	}
	w.pending = kept
	waiting := len(kept)
	t.mu.Unlock()
	for _, v := range out {
		result := "collision"
		if v.rejected {
			result = "counted"
		}
		t.opts.Metrics.Inc(opsmetrics.CounterRejectCollisions, result)
		t.opts.Log.Info("reject judged", "operator", operator, "height", v.height, "result", result)
		if err := t.opts.Outcome(operator, v.height, v.rejected); err != nil {
			t.opts.Log.Warn("reject-rate outcome not recorded", "operator", operator, "err", err)
		}
	}
	return waiting
}

// match is the oldest unused record within window of height. Rejects are matched oldest first, so
// taking the oldest record leaves the most for the later ones.
func (w *worker) match(height, window uint64) *record {
	var best *record
	for _, r := range w.records {
		if !r.used && r.height+window >= height && r.height <= height+window && (best == nil || r.height < best.height) {
			best = r
		}
	}
	return best
}

// expire drops the rejects that waited too long, or all of them once the node no longer keeps the
// blocks they need, and returns how many still wait.
func (t *Tracker) expire(operator string, w *worker, gone bool) int {
	t.mu.Lock()
	now, kept, dropped := t.opts.Now(), w.pending[:0], 0
	for _, p := range w.pending {
		if gone || now.Sub(p.at) >= giveUpAfter {
			dropped++
			continue
		}
		kept = append(kept, p)
	}
	w.pending = kept
	waiting := len(kept)
	t.mu.Unlock()
	if dropped > 0 {
		for range dropped {
			t.opts.Metrics.Inc(opsmetrics.CounterRejectCollisions, "unread")
		}
		t.opts.Log.Warn("rejects not counted: the chain's records of the Worker could not be read", "operator", operator, "rejects", dropped)
	}
	return waiting
}
