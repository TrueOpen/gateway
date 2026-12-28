package ingress

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	nexusv1 "github.com/TrueOpen/nexus/gen/trueopen/nexus/v1"
	taskv1 "github.com/TrueOpen/nexus/gen/trueopen/task/v1"
	"github.com/TrueOpen/nexus/internal/chaincli"
	"github.com/TrueOpen/nexus/internal/checksender"
	"github.com/TrueOpen/nexus/internal/config"
	"github.com/TrueOpen/nexus/internal/kv"
	"github.com/TrueOpen/nexus/internal/signer"
	"github.com/TrueOpen/nexus/internal/types"
)

// checkOrderChain is a chain with one session, on which a Worker waits for its check.
type checkOrderChain struct {
	session chaincli.SessionState
	denom   string
}

func (c checkOrderChain) LatestHeight(context.Context) (uint64, error) { return 1000, nil }
func (c checkOrderChain) QuerySession(context.Context, string) (chaincli.SessionState, error) {
	return c.session, nil
}
func (c checkOrderChain) QueryDispatchRecordByOrder(context.Context, string, uint64) (*taskv1.DispatchRecordState, error) {
	return nil, chaincli.ErrNotFound
}
func (c checkOrderChain) QueryBuilderSetAtHeight(context.Context, uint64) (chaincli.BuilderSet, error) {
	return chaincli.BuilderSet{BuilderSetID: "set", SetHash: strings.Repeat("5a", 32)}, nil
}
func (c checkOrderChain) QueryTimeoutBucket(context.Context, string, uint64, uint64) (chaincli.TimeoutBucketState, error) {
	return chaincli.TimeoutBucketState{Version: 1}, nil
}
func (c checkOrderChain) QueryBusinessDenom(context.Context) (string, error) { return c.denom, nil }
func (c checkOrderChain) Waiting(context.Context, string) ([]string, error) {
	return []string{"worker"}, nil
}

// A check order passes the intake of the users, with both its signatures and the precheck of its
// session, on a Builder that lets no connection in without an API key.
func TestACheckOrderPassesTheIntake(t *testing.T) {
	h := newRegisteredKeyHeader(t)
	key, err := signer.NewFromHex(h.file.SessionKey.PrivateKey, "trueopen")
	if err != nil {
		t.Fatal(err)
	}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	sessionID := h.header.GetSessionId()
	address := *h.keys.state.Key
	state := chaincli.SessionState{
		SessionID: sessionID[2:], Owner: h.file.Account.Bech32, Key: address[:], ExpiryHeight: 100_000, SetHeight: 980, SpendCap: "0", Spent: "0",
		NextExpectedSequence: 7, Balance: "100000000", FrozenTotal: "0", BoundBuilder: "trueopen1builder", BoundChangeHeight: 1,
		FrozenDispatch: &taskv1.DispatchParamsV1{RecordDeadlineBlocks: 50, MaxOrderLifetimeBlocks: 100},
	}
	h.keys.state.ExpiryHeight = state.ExpiryHeight
	h.svc.auth.Precheck, _ = newPrechecker(t, state)
	orders := make(chan types.Order, 1)
	handler := &fakeHandler{onOrder: func(_ context.Context, o types.Order) error {
		orders <- o
		return nil
	}}
	server, err := New(log, config.IngressConfig{APIKeys: []string{"secret"}, IPWhitelist: []string{"10.0.0.0/8"}}, h.svc.auth, handler, WithReadMaxBytes(4))
	if err != nil {
		t.Fatal(err)
	}
	server.taskData = &fakeTaskDataAPI{chunkSize: 4}
	if _, err := server.OpenTaskLocally(context.Background(), h.header, []byte("early"), 4); err == nil {
		t.Fatal("an order before the start")
	}
	server.handler()

	model := strings.Repeat("0a", 32)
	sender, err := checksender.New(checksender.Config{
		Settings: config.CheckSenderConfig{SessionID: sessionID, Interval: time.Millisecond, MaxOrdersPerNodePerDay: 1, Orders: []config.CheckOrderConfig{
			{ModelID: model, ProfileVersion: 1, TaskType: "CHAT", MaxOutputTokens: 64, PriceBid: 1_000_000, MaxFee: 100}}},
		Account: state.Owner, Builder: state.BoundBuilder, ChainID: h.svc.auth.ChainID, Key: key,
		Inputs: map[string][]byte{model: []byte(`{"messages":"{{random}}"}`)},
		Task:   checkOrderChain{session: state}, Hub: checkOrderChain{denom: h.svc.auth.FeeDenom}, Waiting: checkOrderChain{},
		Store: kv.NewMemStore(), Log: log,
	})
	if err != nil {
		t.Fatal(err)
	}
	answers := make(chan error, 1)
	sender.SetSubmit(func(ctx context.Context, header *nexusv1.OpenTaskHeader, input []byte) error {
		_, err := server.OpenTaskLocally(ctx, header, input, 4)
		answers <- err
		return err
	})
	if err := sender.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-answers:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("no order")
	}
	if err := sender.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	if o := <-orders; o.OrderSequence != 7 || o.ModelID != model || o.User != state.Owner {
		t.Fatalf("order %+v", o)
	}
}

func TestAPanicOfTheIntakeEndsOnlyTheOrder(t *testing.T) {
	var handler http.Handler = http.HandlerFunc(func(http.ResponseWriter, *http.Request) { panic("boom") })
	s := &Server{}
	s.local.Store(&handler)
	_, err := s.OpenTaskLocally(context.Background(), &nexusv1.OpenTaskHeader{}, make([]byte, 1<<20), 1024)
	if !errors.Is(err, checksender.ErrPanic) || !strings.Contains(err.Error(), "boom") {
		t.Fatalf("OpenTaskLocally = %v", err)
	}
}
