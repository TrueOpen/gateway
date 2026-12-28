package dispatcher

import (
	"context"
	"encoding/hex"
	"errors"
	"slices"
	"testing"

	"github.com/TrueOpen/wire/dispatch"

	taskv1 "github.com/TrueOpen/nexus/gen/trueopen/task/v1"
	"github.com/TrueOpen/nexus/internal/dispatchdraw"
	"github.com/TrueOpen/nexus/internal/inflight"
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
