// Package checksender sends the check orders of the chain's admission check: ordinary orders, paid
// by an account of the operator, that the dispatcher gives to Workers waiting for their check.
//
// It is a user of this Builder like any other. It has a session, signs with the key registered on
// it, and its orders pass the same intake. When it cannot send, only the check orders stop.
package checksender

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"time"

	nexusv1 "github.com/TrueOpen/nexus/gen/trueopen/nexus/v1"
	taskv1 "github.com/TrueOpen/nexus/gen/trueopen/task/v1"
	"github.com/TrueOpen/nexus/internal/chaincli"
	"github.com/TrueOpen/nexus/internal/config"
	"github.com/TrueOpen/nexus/internal/kv"
	"github.com/TrueOpen/nexus/internal/opsmetrics"
	"github.com/TrueOpen/nexus/internal/signer"
)

// Alert is the "alert" of the log line that says that the check orders stopped.
const Alert = "admission_check_orders_stopped"

// ErrPanic is in the error of a Submit whose intake panicked.
var ErrPanic = errors.New("panic")

const (
	keyPending = "pending"
	keyDay     = "day"

	followEvery   = 3 * time.Second // while an order is on its way
	alertEvery    = time.Hour
	roundTimeout  = 2 * time.Minute
	heightsBehind = 5 // a chain node may answer this far behind another one
)

// Labels of opsmetrics.CounterCheckOrders.
const (
	OrderSent        = "sent"
	OrderRefused     = "refused"      // this Builder did not take it
	OrderRecorded    = "recorded"     // a Worker has it
	OrderNotRecorded = "not_recorded" // no Worker took it; it cost nothing
)

// TaskChain is what the Sender reads from the task chain.
type TaskChain interface {
	LatestHeight(ctx context.Context) (uint64, error)
	QuerySession(ctx context.Context, sessionID string) (chaincli.SessionState, error)
	QueryDispatchRecordByOrder(ctx context.Context, sessionID string, orderSequence uint64) (*taskv1.DispatchRecordState, error)
}

// HubChain is what the Sender reads from the hub.
type HubChain interface {
	QueryBuilderSetAtHeight(ctx context.Context, height uint64) (chaincli.BuilderSet, error)
	QueryTimeoutBucket(ctx context.Context, bucketKey string, version, height uint64) (chaincli.TimeoutBucketState, error)
	QueryBusinessDenom(ctx context.Context) (string, error)
}

// Waiting lists the Workers that wait for a check order of a model (dispatcher.CheckOrders).
type Waiting interface {
	Waiting(ctx context.Context, modelID string) ([]string, error)
}

// Submit gives an order to this Builder's own intake.
type Submit func(ctx context.Context, header *nexusv1.OpenTaskHeader, input []byte) error

// Config is what a Sender needs.
type Config struct {
	Settings config.CheckSenderConfig
	// Account is dispatch.admission_check_account; Builder is this Builder's address.
	Account, Builder, ChainID string
	Inputs                    map[string][]byte // the content of the input files, by model
	Key                       signer.Signer
	Task                      TaskChain
	Hub                       HubChain
	Waiting                   Waiting
	Store                     kv.Store
	Metrics                   *opsmetrics.Registry
	Log                       *slog.Logger
	Now                       func() time.Time // nil is time.Now
}

// Sender sends one check order at a time.
type Sender struct {
	cfg       Config
	session   string // without 0x
	key       sessionKey
	templates []template
	need      uint64 // what the session must have to spend
	submit    Submit

	next      int // the template to look at first
	stopped   string
	broken    string // what panicked; no order is sent until the next start
	alertedAt time.Time

	mu  sync.Mutex
	day dayCount

	cancel context.CancelFunc
	done   chan struct{}
}

// dayCount is how many check orders each operator got in a UTC day.
type dayCount struct {
	Day    string            `json:"day"`
	Orders map[string]uint32 `json:"orders"`
}

// pendingOrder is the order on its way. It is stored before the order is sent, so that a restart
// neither sends a second one nor forgets to count it.
type pendingOrder struct {
	Model    string `json:"model"`
	Sequence uint64 `json:"sequence"`
	Deadline uint64 `json:"deadline"` // the last height at which the chain takes its record
}

// New builds a Sender; Start needs SetSubmit first.
func New(cfg Config) (*Sender, error) {
	if cfg.Task == nil || cfg.Hub == nil || cfg.Waiting == nil || cfg.Store == nil || cfg.Key == nil || cfg.Log == nil {
		return nil, errors.New("check sender: the chain, the store, the key and the log are required")
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	s := &Sender{cfg: cfg, session: strings.TrimPrefix(cfg.Settings.SessionID, "0x"), need: cfg.Settings.MinBalance}
	var err error
	if s.key, err = newSessionKey(cfg.Key); err != nil {
		return nil, fmt.Errorf("check sender: %w", err)
	}
	for _, o := range cfg.Settings.Orders {
		t, err := newTemplate(o, cfg.Inputs[o.ModelID])
		if err != nil {
			return nil, fmt.Errorf("check sender: %w", err)
		}
		s.templates = append(s.templates, t)
		s.need = max(s.need, o.MaxFee)
	}
	if len(s.templates) == 0 {
		return nil, errors.New("check sender: no orders")
	}
	if _, err := s.load(keyDay, &s.day); err != nil {
		return nil, fmt.Errorf("check sender: read the orders of the day: %w", err)
	}
	return s, nil
}

// SetSubmit sets where the orders go.
func (s *Sender) SetSubmit(submit Submit) { s.submit = submit }

// Start begins to send. This Builder's intake must be open.
func (s *Sender) Start(context.Context) error {
	if s.submit == nil {
		return errors.New("check sender: no intake")
	}
	ctx, cancel := context.WithCancel(context.Background())
	s.cancel, s.done = cancel, make(chan struct{})
	s.cfg.Log.Info("check orders on", "account", s.cfg.Account, "session_id", "0x"+s.session,
		"session_key", "0x"+hex.EncodeToString(s.key.address[:]), "models", len(s.templates),
		"max_orders_per_node_per_day", s.cfg.Settings.MaxOrdersPerNodePerDay)
	go func() {
		defer close(s.done)
		for {
			wait := s.cfg.Settings.Interval
			round, end := context.WithTimeout(ctx, roundTimeout)
			busy, err := s.guarded(round)
			end()
			if err != nil && ctx.Err() == nil {
				s.cfg.Log.Warn("check orders: this round failed", "err", err)
			}
			if busy {
				wait = min(wait, followEvery)
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(wait):
			}
		}
	}()
	return nil
}

// Stop ends the sending. An order on its way goes on.
func (s *Sender) Stop(ctx context.Context) error {
	if s.cancel == nil {
		return nil
	}
	s.cancel()
	select {
	case <-s.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Waiting is the list of Config.Waiting without the operators that had their orders of the day.
// The dispatcher draws from it too, so that no order goes to one of those.
func (s *Sender) Waiting(ctx context.Context, modelID string) ([]string, error) {
	all, err := s.cfg.Waiting.Waiting(ctx, modelID)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.day.Day != s.today() {
		return all, nil
	}
	return slices.DeleteFunc(slices.Clone(all), func(operator string) bool {
		return s.day.Orders[operator] >= s.cfg.Settings.MaxOrdersPerNodePerDay
	}), nil
}

// guarded is round, except that a panic, here or in the intake, ends the check orders and nothing
// else: it is a fault of the program, which another order may well meet again.
func (s *Sender) guarded(ctx context.Context) (busy bool, err error) {
	defer func() {
		if p := recover(); p != nil {
			s.broken = fmt.Sprintf("%v\n%s", p, debug.Stack())
		} else if errors.Is(err, ErrPanic) {
			s.broken = err.Error()
		}
		if s.broken != "" {
			s.stop("panic", s.broken)
			busy, err = false, nil
		}
	}()
	if s.broken != "" {
		return false, nil
	}
	return s.round(ctx)
}

// round follows the order on its way and sends the next one. busy asks for another round soon.
func (s *Sender) round(ctx context.Context) (busy bool, err error) {
	head, err := s.cfg.Task.LatestHeight(ctx)
	if err != nil {
		return false, err
	}
	session, err := s.cfg.Task.QuerySession(ctx, s.session)
	if errors.Is(err, chaincli.ErrNotFound) {
		s.stop("session_unusable", "the chain has no such session")
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if out, err := s.follow(ctx, head, session); out || err != nil {
		return out, err
	}
	if reason, detail := s.unusable(session, head); reason != "" {
		s.stop(reason, detail)
		return false, nil
	}
	s.resume()
	for i := range s.templates {
		at := (s.next + i) % len(s.templates)
		t := s.templates[at]
		waiting, err := s.Waiting(ctx, t.ModelID)
		if err != nil {
			return false, err
		}
		if len(waiting) != 0 {
			s.next = (at + 1) % len(s.templates)
			return true, s.send(ctx, t, head, session)
		}
	}
	return false, nil
}

// follow settles the order on its way; out tells that it still is.
func (s *Sender) follow(ctx context.Context, head uint64, session chaincli.SessionState) (out bool, err error) {
	var p pendingOrder
	if found, err := s.load(keyPending, &p); err != nil || !found {
		return false, err
	}
	switch {
	case session.NextExpectedSequence > p.Sequence:
		record, err := s.cfg.Task.QueryDispatchRecordByOrder(ctx, s.session, p.Sequence)
		if err != nil && !errors.Is(err, chaincli.ErrNotFound) {
			return true, err
		}
		if record == nil && head <= p.Deadline+heightsBehind {
			return true, nil // the record comes from a chain node that is behind; ask again
		}
		winner := record.GetWinner().GetOperatorAddress()
		if winner != "" {
			if err := s.count(winner); err != nil {
				return true, err
			}
		}
		s.cfg.Metrics.Inc(opsmetrics.CounterCheckOrders, OrderRecorded)
		s.cfg.Log.Info("check order recorded", "model_id", p.Model, "order_sequence", p.Sequence, "worker", winner)
	case head <= p.Deadline+heightsBehind:
		return true, nil
	default:
		s.cfg.Metrics.Inc(opsmetrics.CounterCheckOrders, OrderNotRecorded)
		s.cfg.Log.Info("check order not recorded: no Worker took it", "model_id", p.Model, "order_sequence", p.Sequence)
	}
	return false, s.cfg.Store.Delete(kv.NSCheckSender, keyPending)
}

// unusable says why no order can be sent on the session, "" if one can.
func (s *Sender) unusable(session chaincli.SessionState, head uint64) (reason, detail string) {
	switch {
	case session.Owner != s.cfg.Account:
		return "session_unusable", "the session belongs to another account than dispatch.admission_check_account"
	case session.Closed || session.PendingWithdrawKind == taskv1.SessionWithdrawKindV1_SESSION_WITHDRAW_KIND_V1_CLOSE:
		return "session_unusable", "the session is closed or closing"
	case session.BoundBuilder != s.cfg.Builder:
		return "session_unusable", "the session is bound to another Builder"
	case !slices.Equal(session.Key, s.key.address[:]):
		return "session_key", fmt.Sprintf("the session's registered key is not 0x%x", s.key.address)
	case session.ExpiryHeight < head+session.FrozenDispatch.GetMaxOrderLifetimeBlocks():
		return "session_key", fmt.Sprintf("the session key expires at height %d", session.ExpiryHeight)
	}
	need := new(big.Int).SetUint64(s.need)
	units := func(v string) *big.Int {
		n, ok := new(big.Int).SetString(v, 10)
		if !ok {
			return new(big.Int)
		}
		return n
	}
	left := units(session.Balance)
	left.Sub(left, units(session.FrozenTotal)).Sub(left, units(session.PendingWithdrawAmount))
	if left.Cmp(need) < 0 {
		return "funds_low", fmt.Sprintf("the session has %s left, below %s", left, need)
	}
	if spendCap := units(session.SpendCap); spendCap.Sign() != 0 && spendCap.Sub(spendCap, units(session.Spent)).Cmp(need) < 0 {
		return "funds_low", fmt.Sprintf("the session key has %s left of its spend cap, below %s", spendCap, need)
	}
	return "", ""
}

func (s *Sender) send(ctx context.Context, t template, head uint64, session chaincli.SessionState) error {
	facts := chainFacts{chainID: s.cfg.ChainID, height: head, session: session}
	var err error
	if facts.feeDenom, err = s.cfg.Hub.QueryBusinessDenom(ctx); err != nil {
		return err
	}
	if facts.builderSet, err = s.cfg.Hub.QueryBuilderSetAtHeight(ctx, head); err != nil {
		return err
	}
	bucket, err := s.cfg.Hub.QueryTimeoutBucket(ctx, defaultTimeoutKey, 0, 0)
	if err != nil {
		return err
	}
	facts.timeoutBucket = bucket.Version
	input := t.fill()
	header, err := t.signedOrder(s.key, facts, input)
	if err != nil {
		return fmt.Errorf("build the check order of model %s: %w", t.ModelID, err)
	}
	pending := pendingOrder{Model: t.ModelID, Sequence: session.NextExpectedSequence,
		Deadline: max(head, session.BoundChangeHeight) + session.FrozenDispatch.GetRecordDeadlineBlocks()}
	if err := s.save(keyPending, pending); err != nil {
		return err
	}
	// Whatever the answer is, the order counts as on its way until the chain has it or takes it no
	// more: an error may also have come after the order was taken.
	if err := s.submit(ctx, header, input); err != nil {
		s.cfg.Metrics.Inc(opsmetrics.CounterCheckOrders, OrderRefused)
		return fmt.Errorf("submit the check order of model %s: %w", t.ModelID, err)
	}
	s.cfg.Metrics.Inc(opsmetrics.CounterCheckOrders, OrderSent)
	s.cfg.Log.Info("check order sent", "model_id", t.ModelID, "order_sequence", pending.Sequence, "task_id", header.GetRequestEnvelope().GetTaskId())
	return nil
}

func (s *Sender) today() string { return s.cfg.Now().UTC().Format(time.DateOnly) }

func (s *Sender) count(operator string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if day := s.today(); s.day.Day != day || s.day.Orders == nil {
		s.day = dayCount{Day: day, Orders: map[string]uint32{}}
	}
	s.day.Orders[operator]++
	return s.save(keyDay, s.day)
}

// stop raises the alert when the check orders stop for a new reason, and again every hour.
func (s *Sender) stop(reason, detail string) {
	now := s.cfg.Now()
	if s.stopped == reason && now.Sub(s.alertedAt) < alertEvery {
		return
	}
	s.stopped, s.alertedAt = reason, now
	s.cfg.Metrics.Inc(opsmetrics.CounterCheckOrders, reason)
	s.cfg.Log.Warn("check orders stopped; other orders go on", "alert", Alert, "reason", reason, "detail", detail,
		"account", s.cfg.Account, "session_id", "0x"+s.session)
}

func (s *Sender) resume() {
	if s.stopped != "" {
		s.cfg.Log.Info("check orders go on", "stopped_for", s.stopped)
		s.stopped = ""
	}
}

func (s *Sender) load(key string, into any) (bool, error) {
	raw, found, err := s.cfg.Store.GetWithError(kv.NSCheckSender, key)
	if err != nil || !found {
		return false, err
	}
	return true, json.Unmarshal(raw, into)
}

func (s *Sender) save(key string, v any) error {
	raw, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return s.cfg.Store.Set(kv.NSCheckSender, key, raw)
}
