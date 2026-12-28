package dispatcher

import (
	"context"
	"encoding/hex"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/TrueOpen/wire/dispatch"

	taskv1 "github.com/TrueOpen/nexus/gen/trueopen/task/v1"
	"github.com/TrueOpen/nexus/internal/dispatchdraw"
	"github.com/TrueOpen/nexus/internal/inflight"
	"github.com/TrueOpen/nexus/internal/types"
)

const checkAccount = "trueopen1checkaccount"

type waitingFor map[string][]string

func (w waitingFor) Waiting(_ context.Context, modelID string) ([]string, error) {
	if w == nil {
		return nil, errors.New("node unreachable")
	}
	return w[modelID], nil
}

// DrawCheck draws the pool members in waiting, by slot.
func (d *fakeDrawer) DrawCheck(ctx context.Context, sessionID [32]byte, sequence, esh uint64, profile dispatchdraw.Profile, maxAttempts uint32, waiting []string) (*dispatchdraw.Draw, error) {
	draw, err := d.Draw(ctx, sessionID, sequence, esh, profile, maxAttempts)
	if err != nil {
		return nil, err
	}
	draw.Drawn = slices.DeleteFunc(slices.Clone(poolMembers), func(m dispatch.RosterMember) bool { return !slices.Contains(waiting, m.OperatorAddress) })
	draw.Pool = dispatchdraw.NewPool(draw.Epoch, profile, draw.Drawn)
	return draw, nil
}

func checkEnv(t *testing.T, waiting CheckOrders) *env {
	e := newEnv(t)
	e.d.cfg.Dispatch.AdmissionCheckAccount, e.d.cfg.CheckOrders = checkAccount, waiting
	e.orderTerms = func(o *taskv1.TaskOrderV3) { o.UserAddress = checkAccount }
	return e
}

func TestCheckOrdersGoToWaitingWorkersOnly(t *testing.T) {
	model := hex.EncodeToString(testModel[:])
	e := checkEnv(t, waitingFor{model: {op3}})
	// The ordinary pool has nobody: a check order needs nobody there.
	e.drawer.cached = dispatchdraw.NewPool(testEpoch, testProfile, nil)
	o := e.order(e.session(0xaa, 0), 0, 1)
	if err := e.d.Probe(context.Background(), o); err != nil {
		t.Fatalf("probe = %v", err)
	}
	e.dispatch(o)
	if operator, _, _ := e.lastOffer(); operator != op3 {
		t.Fatalf("offered to %s, want the waiting Worker %s", operator, op3)
	}
	e.reject()
	if n := len(e.streams.offers()); n != 1 {
		t.Fatalf("%d offers, want none to a Worker that does not wait", n)
	}

	// Another user's order takes the ordinary draw, whoever waits.
	e = checkEnv(t, waitingFor{model: {op3}})
	e.orderTerms = nil
	e.dispatch(e.order(e.session(0xaa, 0), 0, 1))
	if operator, _, _ := e.lastOffer(); operator != op7 {
		t.Fatalf("offered to %s, want the first drawn %s", operator, op7)
	}
}

func TestCheckOrderWithoutWaitingWorkers(t *testing.T) {
	e := checkEnv(t, waitingFor{"another model": {op3}})
	o := e.order(e.session(0xaa, 0), 0, 1)
	e.dispatch(o)
	if len(e.streams.offers()) != 0 || e.ledgerState(o) != inflight.StateFailed {
		t.Fatalf("offers = %d, state = %v", len(e.streams.offers()), e.ledgerState(o))
	}
	// An unreadable list says nothing about who waits: the order waits too.
	e = checkEnv(t, waitingFor(nil))
	o = e.order(e.session(0xaa, 0), 0, 1)
	e.dispatch(o)
	if len(e.streams.offers()) != 0 || e.ledgerState(o) == inflight.StateFailed {
		t.Fatalf("offers = %d, state = %v", len(e.streams.offers()), e.ledgerState(o))
	}
}

type panicking struct{}

func (panicking) Waiting(context.Context, string) ([]string, error) { panic("boom") }

// A panic in the draw of a check order fails that order, also when it is taken up again after a
// restart, and leaves the others alone.
func TestAPanicInTheDrawOfACheckOrderFailsOnlyIt(t *testing.T) {
	model := hex.EncodeToString(testModel[:])
	e := checkEnv(t, waitingFor{model: {op3}})
	check := e.order(e.session(0xaa, 0), 0, 1)
	e.d.cfg.CheckOrders = panicking{}
	e.dispatch(check)
	if len(e.streams.offers()) != 0 || e.ledgerState(check) != inflight.StateFailed {
		t.Fatalf("offers = %d, state = %v", len(e.streams.offers()), e.ledgerState(check))
	}
	e.restartChecks(panicking{})
	e.orderTerms = nil
	e.dispatch(e.order(e.session(0xab, 0), 0, 2))
	if n := len(e.streams.offers()); n != 1 {
		t.Fatalf("%d offers, want the ordinary order offered", n)
	}

	// The same for the drawer itself.
	e = checkEnv(t, waitingFor{model: {op3}})
	e.d.cfg.Drawer = panickingDrawer{e.drawer}
	check = e.order(e.session(0xaa, 0), 0, 1)
	e.dispatch(check)
	e.orderTerms = nil
	e.dispatch(e.order(e.session(0xab, 0), 0, 2))
	if n := len(e.streams.offers()); n != 1 || e.ledgerState(check) != inflight.StateFailed {
		t.Fatalf("offers = %d, state = %v", n, e.ledgerState(check))
	}
}

type panickingDrawer struct{ *fakeDrawer }

func (panickingDrawer) DrawCheck(context.Context, [32]byte, uint64, uint64, dispatchdraw.Profile, uint32, []string) (*dispatchdraw.Draw, error) {
	panic("boom")
}

// A Worker is offered one check order of a model at a time: a second one waits for nothing and
// passes it over until the first is on chain, is refused, or can no longer be recorded.
func TestOneCheckOrderAtATime(t *testing.T) {
	waiting := waitingFor{hex.EncodeToString(testModel[:]): {op3}}
	sessions := byte(0xa0)
	next := func(e *env) (string, types.Order) {
		sessions++
		s := e.session(sessions, 0)
		return s, e.order(s, 0, sessions)
	}
	for _, tc := range []struct {
		name string
		end  func(e *env, session string)
		open bool
	}{
		{"offered", func(*env, string) {}, false},
		{"offered, after a restart", func(e *env, _ string) { e.restartChecks(waiting) }, false},
		{"accepted", func(e *env, _ string) { e.accept() }, false},
		{"accepted, after a restart", func(e *env, _ string) { e.accept(); e.restartChecks(waiting) }, false},
		{"record refused", func(e *env, s string) {
			e.accept()
			if err := e.d.RecordRejected(s, 0, errors.New("refused")); err != nil {
				e.t.Fatal(err)
			}
		}, false},
		{"recorded", func(e *env, s string) {
			e.accept()
			if err := e.d.Recorded(s, 0, testESH+1); err != nil {
				e.t.Fatal(err)
			}
		}, true},
		{"rejected", func(e *env, _ string) { e.reject() }, true},
		{"timed out", func(e *env, _ string) { e.clock.advance(time.Hour) }, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := checkEnv(t, waiting)
			s, first := next(e)
			e.dispatch(first)
			if n := len(e.streams.offers()); n != 1 {
				t.Fatalf("%d offers of the first order", n)
			}
			tc.end(e, s)
			_, second := next(e)
			before := len(e.streams.offers())
			e.dispatch(second)
			if offered := len(e.streams.offers()) > before; offered != tc.open {
				t.Fatalf("second check order offered = %v, want %v", offered, tc.open)
			}
			if !tc.open && e.ledgerState(second) != inflight.StateFailed {
				t.Fatalf("second check order is %v", e.ledgerState(second))
			}
		})
	}
}

// The turns are of one Worker and one model, and ordinary orders take none.
func TestCheckTurnsBindOneWorkerAndModel(t *testing.T) {
	e := checkEnv(t, waitingFor{hex.EncodeToString(testModel[:]): {op3, op7}})
	e.dispatch(e.order(e.session(0xaa, 0), 0, 1))
	e.dispatch(e.order(e.session(0xab, 0), 0, 2))
	offers := operatorsOf(e.streams.offers())
	if len(offers) != 2 || offers[0] == offers[1] {
		t.Fatalf("offers went to %v, want one to each waiting Worker", offers)
	}
	e.orderTerms = nil
	e.dispatch(e.order(e.session(0xac, 0), 0, 3))
	if n := len(e.streams.offers()); n != 3 {
		t.Fatalf("%d offers, want the ordinary order offered too", n)
	}

	var turns checkTurns
	worker, other := checkTurn{operator: op3, model: "a"}, checkTurn{operator: op3, model: "b"}
	if !turns.take(worker, "1", 20, 10) || !turns.take(worker, "1", 20, 10) || !turns.take(other, "2", 20, 10) {
		t.Fatal("a free turn was refused")
	}
	if turns.take(worker, "2", 20, 20) {
		t.Fatal("a turn was given twice")
	}
	if !turns.take(worker, "2", 40, 21) {
		t.Fatal("a turn outlived the deadline of its order")
	}
}

func (e *env) restartChecks(waiting CheckOrders) {
	e.t.Helper()
	if err := e.d.Stop(context.Background()); err != nil {
		e.t.Fatal(err)
	}
	e.open(e.store)
	e.d.cfg.Dispatch.AdmissionCheckAccount, e.d.cfg.CheckOrders = checkAccount, waiting
	if err := e.d.Start(context.Background()); err != nil {
		e.t.Fatal(err)
	}
}
