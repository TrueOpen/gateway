package app

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	hubv1 "github.com/TrueOpen/nexus/gen/trueopen/hub/v1"
	taskv1 "github.com/TrueOpen/nexus/gen/trueopen/task/v1"
	"github.com/TrueOpen/nexus/internal/chaincli"
	"github.com/TrueOpen/nexus/internal/config"
	"github.com/TrueOpen/nexus/internal/workerquota"
)

type fakeRecordWindow struct {
	blocks uint64
	err    error
	reads  int
}

func (f *fakeRecordWindow) QueryDispatchParams(context.Context) (*taskv1.DispatchParamsV1, error) {
	f.reads++
	return &taskv1.DispatchParamsV1{RecordDeadlineBlocks: f.blocks}, f.err
}

func TestBootstrapMarginLength(t *testing.T) {
	for _, c := range []struct {
		name            string
		blocks          uint64
		fixed, interval time.Duration
		want            time.Duration
	}{
		{"short window takes the least margin", 20, 0, 500 * time.Millisecond, 10 * time.Minute},
		{"twice the window at the slow block time", 600, 0, 500 * time.Millisecond, time.Hour},
		{"twice the window at a longer configured block time", 600, 0, 6 * time.Second, 2 * time.Hour},
		{"a configured margin", 600, 15 * time.Minute, 0, 15 * time.Minute},
		{"a configured margin is never below the least", 600, time.Minute, 0, 10 * time.Minute},
		{"a window beyond any time", ^uint64(0), 0, 0, 1<<63 - 1},
	} {
		m := newBootstrapMargin(&fakeRecordWindow{blocks: c.blocks}, c.fixed, c.interval, func() time.Time { return time.Unix(1, 0) })
		if got, ok := m.margin(context.Background()); !ok || got != c.want {
			t.Errorf("%s: margin %v, %v, want %v", c.name, got, ok, c.want)
		}
	}
}

// Bootstrap funds count in the bond and the quota of a Worker until the margin before their end,
// and not from there on. The liability, which only decides who is on a stakeless roster, follows
// the chain's figures all along.
func TestBootstrapFundsStopCountingBeforeTheirEnd(t *testing.T) {
	const end = 1_797_120_000
	current := chaincli.WorkerBondFloors{2: 1200}
	view := func(effective, available, bootstrap uint64) *chaincli.BondAdmission {
		a := &chaincli.BondAdmission{Effective: effective, Available: available, Floors: current, Bootstrap: bootstrap}
		if bootstrap > 0 {
			a.BootstrapEnd = end
		}
		return a
	}
	views := map[string]*chaincli.BondAdmission{
		"own": view(1200, 1200, 0), "mixed": view(1200, 1100, 200), "only": view(1200, 1200, 1200), "spare": view(1500, 1500, 300),
	}
	bonds := map[string]bondRow{}
	states := map[string]*hubv1.ServiceBondState{}
	for name, a := range views {
		row := bonded(a.Effective - a.Bootstrap)
		row.admission = a
		bonds[name] = row
		states[name] = &hubv1.ServiceBondState{ActiveBond: a.Effective - a.Bootstrap, ReservedLiability: a.Effective - a.Available}
	}
	type answer struct {
		bond, quota, remaining uint64
		offered                bool
	}
	full := map[string]answer{"own": {1200, 2400, 2300, true}, "mixed": {1200, 2400, 2300, true}, "only": {1200, 2400, 2300, true}, "spare": {1500, 3000, 2900, true}}
	near := map[string]answer{"own": {1200, 2400, 2300, true}, "mixed": {1000, 2000, 1900, false}, "only": {0, 0, 0, false}, "spare": {1200, 2400, 2300, true}}
	for _, c := range []struct {
		name   string
		left   time.Duration // to the end of the funds
		window fakeRecordWindow
		want   map[string]answer
	}{
		{"days before", 72 * time.Hour, fakeRecordWindow{blocks: 600}, full},
		{"one second outside the margin", time.Hour + time.Second, fakeRecordWindow{blocks: 600}, full},
		{"at the margin", time.Hour, fakeRecordWindow{blocks: 600}, near},
		{"just before the end", time.Second, fakeRecordWindow{blocks: 600}, near},
		{"past the end by this clock", -time.Second, fakeRecordWindow{blocks: 600}, near},
		{"record window not known", 72 * time.Hour, fakeRecordWindow{err: errors.New("down")}, near},
	} {
		t.Run(c.name, func(t *testing.T) {
			now := func() time.Time { return time.Unix(end, 0).Add(-c.left) }
			margin := newBootstrapMargin(&c.window, 0, 500*time.Millisecond, now)
			chain := &floorChain{floors: current, tier: 2, epochLength: 100, bonds: bonds}
			f := newWorkerBondFloor(chain, chain, time.Second, now, func() uint64 { return 250 })
			f.multiples, f.bootstrap = fixedMultiple(400), margin
			l := newWorkerLiability(&fakeLiabilityChain{epochLength: 100, bonds: states, admissions: views}, nil, now, func() uint64 { return 250 })
			ctx := context.Background()
			for operator, want := range c.want {
				below, known, bond, _ := f.BelowFloor(ctx, operator, []byte{0xaa}, 1)
				if !known || below == want.offered || bond != want.bond {
					t.Errorf("%s: floor: below %v known %v bond %d, want %+v", operator, below, known, bond, want)
				}
				if below, known, bond, _ = f.BelowMultiple(ctx, operator, 3); !known || below == want.offered || bond != want.bond {
					t.Errorf("%s: multiple: below %v known %v bond %d, want %+v", operator, below, known, bond, want)
				}
				row, ok := l.readBond(ctx, operator)
				if !ok {
					t.Fatalf("%s: no bond row", operator)
				}
				if effective, available, ok := l.bondForAdmission(ctx, row); !ok || effective != views[operator].Effective || available != views[operator].Available {
					t.Errorf("%s: liability: effective %d available %d, want %+v", operator, effective, available, views[operator])
				}
				quota := 2 * views[operator].Effective
				q := f.quotaInForce(ctx, operator, workerquota.Facts{Enforced: true, Quota: quota, ReservedValue: 60, SettledValue: 40, Remaining: quota - 100})
				if q.Quota != want.quota || q.Remaining != want.remaining {
					t.Errorf("%s: quota %d remaining %d, want %+v", operator, q.Quota, q.Remaining, want)
				}
			}
		})
	}
}

// Whatever this Builder still offers on bootstrap funds is recorded before they run out: at the last
// moment they count, an order recorded at the end of its window finds them in force, also with blocks
// as slow as slowBlockInterval. An order offered later is covered without them, so a record on either
// side of the end is admitted.
func TestNoOfferOnBootstrapFundsIsRecordedAfterTheirEnd(t *testing.T) {
	const end, floor = int64(1_797_120_000), uint64(1200)
	for _, blocks := range []uint64{1, 20, 200, 600, 5000} {
		longest := time.Duration(blocks) * slowBlockInterval
		a := &chaincli.BondAdmission{Effective: floor, Available: floor, Bootstrap: 200, BootstrapEnd: uint64(end)}
		covered := &chaincli.BondAdmission{Effective: floor + 200, Available: floor + 200, Bootstrap: 200, BootstrapEnd: uint64(end)}
		offered, refused := 0, 0
		for left := -time.Minute; left <= 3*longest+time.Hour; left += 30 * time.Second {
			at := time.Unix(end, 0).Add(-left)
			m := newBootstrapMargin(&fakeRecordWindow{blocks: blocks}, 0, 0, func() time.Time { return at })
			for _, w := range []*chaincli.BondAdmission{a, covered} {
				if w.Effective-m.without(context.Background(), w) < floor {
					refused++
					continue
				}
				offered++
				counted := w.Effective // what the chain counts at the record
				if !at.Add(longest).Before(time.Unix(end, 0)) {
					counted -= w.Bootstrap
				}
				if counted < floor {
					t.Fatalf("window of %d blocks: an order offered %v before the end is refused at its record", blocks, left)
				}
			}
		}
		if offered == 0 || refused == 0 {
			t.Fatalf("window of %d blocks: offered %d refused %d, want both", blocks, offered, refused)
		}
	}
}

func TestBootstrapMarginReadsTheWindowOnlyWhenNeeded(t *testing.T) {
	now := time.Unix(1_000_000, 0)
	window := &fakeRecordWindow{blocks: 600}
	m := newBootstrapMargin(window, 0, 0, func() time.Time { return now })
	ctx := context.Background()
	funds := &chaincli.BondAdmission{Effective: 5, Bootstrap: 5, BootstrapEnd: 2_000_000}
	if m.without(ctx, &chaincli.BondAdmission{Effective: 5}) != 0 || window.reads != 0 {
		t.Fatalf("a Worker without bootstrap funds: %d reads, want none", window.reads)
	}
	for range 3 {
		if m.without(ctx, funds) != 0 {
			t.Fatal("funds far from their end are left out")
		}
	}
	if window.reads != 1 {
		t.Fatalf("%d reads, want 1", window.reads)
	}
	now, window.err = now.Add(time.Minute), errors.New("down")
	if m.without(ctx, funds) != 0 || window.reads != 2 {
		t.Fatalf("a failed read must keep the older window (%d reads)", window.reads)
	}
	if got := (*bootstrapMargin)(nil).without(ctx, funds); got != 5 {
		t.Fatalf("without a margin %d is left out, want all bootstrap funds", got)
	}
}

// quotaFloorChain serves the reads workerQuota needs.
type quotaFloorChain struct {
	floorChain
	quota chaincli.WorkerQuota
}

func (c *quotaFloorChain) QueryWorkerQuota(context.Context, string) (chaincli.WorkerQuota, error) {
	return c.quota, nil
}

// The ledger the dispatcher uses offers only what the quota covers without the funds near their
// end; a quota that is not enforced asks for no bond, and one whose bond cannot be read covers
// nothing.
func TestQuotaLedgerLeavesOutFundsNearTheirEnd(t *testing.T) {
	end := uint64(time.Now().Add(time.Minute).Unix())
	row := bonded(1000)
	row.admission = &chaincli.BondAdmission{Effective: 1200, Available: 1200, Bootstrap: 200, BootstrapEnd: end}
	ledger := func(chain *quotaFloorChain) *workerquota.Ledger {
		od := &orderDispatch{}
		workerQuota(orderDispatchDeps{Config: config.DispatchConfig{WorkerQuotaRefreshMs: 1000}, HubChain: chain}, od)
		return od.Quota
	}
	ctx := context.Background()
	enforced := chaincli.WorkerQuota{Enforced: true, Quota: 2400, ReservedValue: 100, Remaining: 2300}
	l := ledger(&quotaFloorChain{floorChain{bonds: map[string]bondRow{"w": row}}, enforced})
	if d := l.Check(ctx, "w", "o", 1901); d.OK || d.Reason != workerquota.ReasonQuota || d.Facts.Quota != 2000 {
		t.Fatalf("above what is left without the funds: %+v", d)
	}
	if d := l.Admit(ctx, "w", "o", 1901, time.Second); d.OK || d.Reason != workerquota.ReasonQuota {
		t.Fatalf("admitted above what is left without the funds: %+v", d)
	}
	if d := l.Admit(ctx, "w", "o", 1900, time.Second); !d.OK {
		t.Fatalf("within what is left without the funds: %+v", d)
	}
	reported := workerquota.AsReported(ctx)
	if d := l.Check(reported, "w", "o", 2300); !d.OK || d.Facts.Quota != 2400 {
		t.Fatalf("as reported: %+v", d)
	}
	if d := l.Check(reported, "w", "o", 2301); d.OK {
		t.Fatalf("above the quota as reported: %+v", d)
	}
	off := &quotaFloorChain{floorChain{bonds: map[string]bondRow{"w": row}}, chaincli.WorkerQuota{Quota: 2400}}
	if d := ledger(off).Check(ctx, "w", "o", 9999); !d.OK || off.bondReads != 0 {
		t.Fatalf("not enforced: %+v after %d bond reads", d, off.bondReads)
	}
	down := &quotaFloorChain{floorChain{bondErr: errors.New("down")}, enforced}
	if d := ledger(down).Check(ctx, "w", "o", 1); d.OK {
		t.Fatalf("a bond that cannot be read: %+v", d)
	}
	if d := ledger(down).Check(reported, "w", "o", 2300); !d.OK {
		t.Fatalf("as reported with a bond that cannot be read: %+v", d)
	}
}

// A bond row without admission amounts is logged, at most once per interval over all Workers; a row
// with them, or no row, is not.
func TestBondWithoutAdmissionAmountsIsLogged(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	reported := bonded(1200)
	reported.admission = &chaincli.BondAdmission{Effective: 1200, Available: 1200}
	chain := &floorChain{bonds: map[string]bondRow{"new": reported, "old1": bonded(1), "old2": bonded(2)}}
	f := newWorkerBondFloor(chain, chain, time.Second, func() time.Time { return now }, func() uint64 { return 0 })
	var out bytes.Buffer
	f.log = slog.New(slog.NewTextHandler(&out, nil))
	lines := func(want int, operators ...string) {
		t.Helper()
		for _, operator := range operators {
			if _, ok := f.readBond(context.Background(), operator); !ok {
				t.Fatalf("%s: bond not read", operator)
			}
		}
		if got := strings.Count(out.String(), "reports no admission amounts"); got != want {
			t.Fatalf("after %v: %d lines, want %d", operators, got, want)
		}
	}
	lines(0, "new", "none")
	lines(1, "old1", "old2")
	now = now.Add(unreportedLogInterval - time.Second)
	lines(1, "old1")
	now = now.Add(2 * time.Second)
	lines(2, "old2")
}
