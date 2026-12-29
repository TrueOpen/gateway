package checksender

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	nexusv1 "github.com/TrueOpen/nexus/gen/trueopen/nexus/v1"
	taskv1 "github.com/TrueOpen/nexus/gen/trueopen/task/v1"
	"github.com/TrueOpen/nexus/internal/chaincli"
	"github.com/TrueOpen/nexus/internal/config"
	"github.com/TrueOpen/nexus/internal/kv"
	"github.com/TrueOpen/nexus/internal/opsmetrics"
	"github.com/TrueOpen/nexus/internal/signer"
)

const (
	testBuilder = "builder"
	recordIn    = 40
	lifetime    = 200
)

var (
	testSession = strings.Repeat("5e", 32)
	modelA      = strings.Repeat("0a", 32)
	modelB      = strings.Repeat("0b", 32)
)

// world is the chain, the intake and the clock of a test.
type world struct {
	t       *testing.T
	head    uint64
	session chaincli.SessionState
	winners map[uint64]string
	waiting map[string][]string
	sent    []*nexusv1.OpenTaskHeader
	inputs  []string
	refuse  error
	now     time.Time
	store   kv.Store
	log     bytes.Buffer
	metrics *opsmetrics.Registry
	*Sender
}

func (w *world) LatestHeight(context.Context) (uint64, error) { return w.head, nil }

func (w *world) QuerySession(context.Context, string) (chaincli.SessionState, error) {
	return w.session, nil
}

func (w *world) QueryDispatchRecordByOrder(_ context.Context, _ string, sequence uint64) (*taskv1.DispatchRecordState, error) {
	if winner, ok := w.winners[sequence]; ok {
		return &taskv1.DispatchRecordState{Winner: &taskv1.CandidateMemberRefV1{OperatorAddress: winner}}, nil
	}
	return nil, chaincli.ErrNotFound
}

func (w *world) QueryBuilderSetAtHeight(context.Context, uint64) (chaincli.BuilderSet, error) {
	return chaincli.BuilderSet{BuilderSetID: "set", SetHash: strings.Repeat("5a", 32)}, nil
}

func (w *world) QueryTimeoutBucket(context.Context, string, uint64, uint64) (chaincli.TimeoutBucketState, error) {
	return chaincli.TimeoutBucketState{Version: 3}, nil
}

func (w *world) QueryBusinessDenom(context.Context) (string, error) { return "uusdc", nil }

type waitingList map[string][]string

func (l waitingList) Waiting(_ context.Context, model string) ([]string, error) { return l[model], nil }

func order(model string) config.CheckOrderConfig {
	return config.CheckOrderConfig{ModelID: model, ProfileVersion: 1, TaskType: "CHAT", MaxOutputTokens: 64, PriceBid: 1_000_000, MaxFee: 100}
}

func newWorld(t *testing.T) *world {
	key, err := signer.NewFromHex(strings.Repeat("11", 32), "trueopen")
	if err != nil {
		t.Fatal(err)
	}
	session, err := newSessionKey(key)
	if err != nil {
		t.Fatal(err)
	}
	w := &world{
		t: t, head: 1000, winners: map[uint64]string{}, waiting: map[string][]string{}, store: kv.NewMemStore(),
		now: time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC),
		session: chaincli.SessionState{
			SessionID: testSession, Owner: key.Address(), BoundBuilder: testBuilder, Key: session.address[:],
			ExpiryHeight: 100_000, SpendCap: "5000", Spent: "0", Balance: "5000", FrozenTotal: "0", NextExpectedSequence: 4,
			FrozenDispatch: &taskv1.DispatchParamsV1{RecordDeadlineBlocks: recordIn, MaxOrderLifetimeBlocks: lifetime},
		},
	}
	w.restart()
	return w
}

// restart builds the Sender again on the same store.
func (w *world) restart() {
	w.t.Helper()
	key, err := signer.NewFromHex(strings.Repeat("11", 32), "trueopen")
	if err != nil {
		w.t.Fatal(err)
	}
	w.metrics = opsmetrics.New()
	w.Sender, err = New(Config{
		Settings: config.CheckSenderConfig{SessionID: "0x" + testSession, Interval: time.Second, MaxOrdersPerNodePerDay: 2, MinBalance: 500,
			Orders: []config.CheckOrderConfig{order(modelA), order(modelB)}},
		Account: key.Address(), Builder: testBuilder, ChainID: "chain",
		Inputs: map[string][]byte{modelA: []byte(`{"q":"{{random}}"}`), modelB: []byte(`{"seed":{{seed}}}`)},
		Key:    key, Task: w, Hub: w, Waiting: waitingList(w.waiting), Store: w.store, Metrics: w.metrics,
		Log: slog.New(slog.NewTextHandler(io.MultiWriter(&w.log), nil)), Now: func() time.Time { return w.now },
	})
	if err != nil {
		w.t.Fatal(err)
	}
	w.SetSubmit(func(_ context.Context, header *nexusv1.OpenTaskHeader, input []byte) error {
		w.sent, w.inputs = append(w.sent, header), append(w.inputs, string(input))
		return w.refuse
	})
}

// look runs a round and checks whether it asks for another one soon, and the orders sent so far.
func (w *world) look(busy bool, sent int) {
	w.t.Helper()
	got, err := w.round(context.Background())
	if err != nil {
		w.t.Fatal(err)
	}
	if got != busy || len(w.sent) != sent {
		w.t.Fatalf("busy %v with %d orders sent, want %v with %d\n%s", got, len(w.sent), busy, sent, w.log.String())
	}
}

// recorded puts the order on its way on the chain, with winner.
func (w *world) recorded(winner string) {
	w.winners[w.session.NextExpectedSequence] = winner
	w.session.NextExpectedSequence++
}

func (w *world) alerts() int { return strings.Count(w.log.String(), Alert) }

func TestOneOrderAtATime(t *testing.T) {
	w := newWorld(t)
	w.look(false, 0) // nobody waits
	w.waiting[modelA] = []string{"n1", "n2"}
	w.look(true, 1)
	w.look(true, 1)
	w.restart()
	w.look(true, 1) // a restart does not forget it
	w.recorded("n1")
	w.look(true, 2)
	if a, b := w.sent[0], w.sent[1]; a.GetOrderSequence() != 4 || b.GetOrderSequence() != 5 || a.GetInputHash() == b.GetInputHash() {
		t.Fatalf("orders %v, %v", a, b)
	}
	if !regexp.MustCompile(`^\{"q":"[0-9a-f]{16}"\}$`).MatchString(w.inputs[0]) {
		t.Fatalf("input %s", w.inputs[0])
	}
	w.waiting[modelA] = nil
	w.recorded("n2")
	w.look(false, 2)
}

func TestARecordThatIsNotReadableYetIsAwaited(t *testing.T) {
	w := newWorld(t)
	w.waiting[modelA] = []string{"n1"}
	w.look(true, 1)
	w.session.NextExpectedSequence++
	w.look(true, 1)
	w.winners[4] = "n1"
	w.look(true, 2)
	if w.day.Orders["n1"] != 1 {
		t.Fatalf("counted %v", w.day.Orders)
	}
	// One that the chain never shows does not block the next.
	w.session.NextExpectedSequence++
	w.head += recordIn + heightsBehind + 1
	w.look(true, 3)
}

func TestAnOrderNobodyTookIsSentAgain(t *testing.T) {
	for _, refuse := range []error{nil, errors.New("intake is closed")} {
		w := newWorld(t)
		w.waiting[modelA] = []string{"n1"}
		w.refuse = refuse
		if _, err := w.round(context.Background()); (err != nil) != (refuse != nil) {
			t.Fatal(err)
		}
		w.refuse = nil
		w.head += recordIn + heightsBehind
		w.look(true, 1) // the chain may still take it, whatever this Builder answered
		w.head++
		w.look(true, 2)
		if w.sent[1].GetOrderSequence() != 4 {
			t.Fatal("the sequence was never used")
		}
		if got, _ := w.Waiting(context.Background(), modelA); len(got) != 1 {
			t.Fatal("it does not count")
		}
	}
}

// What the intake answers says nothing about the Worker: an order that came back with an error is
// one like any other once the chain has it, and no word about its Worker is sent or stored but
// the count of its orders.
func TestAnErrorOfTheIntakeIsNoVerdict(t *testing.T) {
	w := newWorld(t)
	w.waiting[modelA] = []string{"n1"}
	w.refuse = errors.New("the Worker has no weight for the order's model profile")
	if busy, err := w.round(context.Background()); !busy || err == nil {
		t.Fatalf("busy %v, %v", busy, err)
	}
	w.refuse = nil
	w.look(true, 1)
	w.recorded("n1")
	w.waiting[modelA] = nil // the chain passed the Worker
	w.look(false, 1)
	if w.day.Orders["n1"] != 1 || w.alerts() != 0 {
		t.Fatalf("counted %v, log %s", w.day.Orders, w.log.String())
	}
}

func TestDailyLimit(t *testing.T) {
	w := newWorld(t)
	w.waiting[modelA] = []string{"n1", "n2"}
	w.waiting[modelB] = []string{"n1"}
	for i := 1; i <= 2; i++ {
		w.look(true, i)
		w.recorded("n1")
	}
	w.look(true, 3)
	for _, restart := range []bool{false, true} {
		if restart {
			w.restart()
		}
		a, _ := w.Waiting(context.Background(), modelA)
		b, _ := w.Waiting(context.Background(), modelB)
		if !slices.Equal(a, []string{"n2"}) || len(b) != 0 {
			t.Fatalf("waiting %v, %v", a, b)
		}
	}
	if !slices.Equal(w.waiting[modelA], []string{"n1", "n2"}) {
		t.Fatal("the source changed")
	}
	w.waiting[modelA] = []string{"n1"}
	w.recorded("n2")
	w.look(false, 3)
	w.now = w.now.Add(14 * time.Hour)
	w.look(true, 4)
}

func TestModelsTakeTurns(t *testing.T) {
	w := newWorld(t)
	w.waiting[modelA], w.waiting[modelB] = []string{"n1"}, []string{"n2"}
	for i := 1; i <= 2; i++ {
		w.look(true, i)
		w.recorded("n3")
	}
	if !strings.HasPrefix(w.inputs[0], `{"q"`) || !strings.HasPrefix(w.inputs[1], `{"seed"`) {
		t.Fatalf("inputs %v", w.inputs)
	}
}

func TestTheOrdersStopWithAnAlert(t *testing.T) {
	for name, tc := range map[string]struct {
		change func(*chaincli.SessionState)
		reason string
	}{
		"balance":         {func(s *chaincli.SessionState) { s.Balance = "499" }, "funds_low"},
		"frozen":          {func(s *chaincli.SessionState) { s.FrozenTotal = "4600" }, "funds_low"},
		"withdrawal":      {func(s *chaincli.SessionState) { s.PendingWithdrawAmount = "4600" }, "funds_low"},
		"spend cap":       {func(s *chaincli.SessionState) { s.Spent = "4600" }, "funds_low"},
		"key expires":     {func(s *chaincli.SessionState) { s.ExpiryHeight = 1199 }, "session_key"},
		"another key":     {func(s *chaincli.SessionState) { s.Key = make([]byte, 20) }, "session_key"},
		"no key":          {func(s *chaincli.SessionState) { s.Key = nil }, "session_key"},
		"closed":          {func(s *chaincli.SessionState) { s.Closed = true }, "session_unusable"},
		"another Builder": {func(s *chaincli.SessionState) { s.BoundBuilder = "other" }, "session_unusable"},
		"another owner":   {func(s *chaincli.SessionState) { s.Owner = "other" }, "session_unusable"},
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t)
			good := w.session
			tc.change(&w.session)
			w.look(false, 0)
			w.waiting[modelA] = []string{"n1"}
			w.look(false, 0)
			if w.alerts() != 1 || !strings.Contains(w.log.String(), "reason="+tc.reason) {
				t.Fatalf("log: %s", w.log.String())
			}
			w.now = w.now.Add(alertEvery)
			w.look(false, 0)
			if n := w.metrics.Snapshot().Counters[opsmetrics.CounterCheckOrders][tc.reason]; w.alerts() != 2 || n != 2 {
				t.Fatalf("%d alerts, counted %d, after an hour", w.alerts(), n)
			}
			w.session = good
			w.look(true, 1)
		})
	}
	w := newWorld(t)
	w.session.SpendCap = "0" // no cap
	w.session.Spent = "4600"
	w.waiting[modelA] = []string{"n1"}
	w.look(true, 1)
}

func TestAPanicEndsOnlyTheCheckOrders(t *testing.T) {
	for name, submit := range map[string]Submit{
		"in the sender": func(context.Context, *nexusv1.OpenTaskHeader, []byte) error { panic("boom") },
		"in the intake": func(context.Context, *nexusv1.OpenTaskHeader, []byte) error { return fmt.Errorf("%w: boom", ErrPanic) },
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t)
			w.waiting[modelA] = []string{"n1"}
			calls := 0
			w.SetSubmit(func(ctx context.Context, h *nexusv1.OpenTaskHeader, in []byte) error {
				calls++
				return submit(ctx, h, in)
			})
			for range 3 {
				if busy, err := w.guarded(context.Background()); busy || err != nil {
					t.Fatalf("busy %v, %v", busy, err)
				}
				w.head += recordIn + heightsBehind + 1
			}
			if calls != 1 || w.alerts() != 1 || !strings.Contains(w.log.String(), "reason=panic") || !strings.Contains(w.log.String(), "boom") {
				t.Fatalf("%d orders, log %s", calls, w.log.String())
			}
			w.now = w.now.Add(alertEvery)
			if _, _ = w.guarded(context.Background()); w.alerts() != 2 {
				t.Fatal("the alert is repeated")
			}
			// The dispatcher still reads the list.
			if got, err := w.Waiting(context.Background(), modelA); err != nil || len(got) != 1 {
				t.Fatalf("waiting %v, %v", got, err)
			}
		})
	}
}

func TestEveryOrderNeedsAnInputOfItsOwn(t *testing.T) {
	if _, err := newTemplate(order(modelA), []byte(`{"q":"hello"}`)); err == nil {
		t.Fatal("a fixed input is refused")
	}
}
