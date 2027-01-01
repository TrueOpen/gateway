package handraise

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	taskv1 "github.com/TrueOpen/nexus/gen/trueopen/task/v1"
)

var writeVerdicts = flag.Bool("write-verdicts", false, "rewrite testdata/verdicts.golden from this tree")

// verdicts judges one fixed batch of handraises and describes each verdict in full: the error text,
// the error codes it matches, the trace it leaves, and the operator's current handraise and
// watermark afterwards. seen gets each error as Accept returned it.
func verdicts(t *testing.T, seen func(name string, err error)) string {
	type step struct {
		name string
		run  func(e *env, c cortex) *taskv1.StandingHandraiseV1
	}
	other := newSigner(t, 0x22).Address()
	edit := func(change func(*taskv1.StandingHandraiseV1)) func(*env, cortex) *taskv1.StandingHandraiseV1 {
		return func(e *env, c cortex) *taskv1.StandingHandraiseV1 {
			h := e.handraise(c, 101, 2)
			change(h)
			return signHandraise(e.t, c.key, h)
		}
	}
	with := func(prepare func(e *env, c cortex)) func(*env, cortex) *taskv1.StandingHandraiseV1 {
		return func(e *env, c cortex) *taskv1.StandingHandraiseV1 {
			prepare(e, c)
			return e.handraise(c, 101, 2)
		}
	}
	steps := []step{
		{"accepted", with(func(*env, cortex) {})},
		{"resend of the current one", func(e *env, c cortex) *taskv1.StandingHandraiseV1 { return e.handraise(c, 100, 1) }},
		{"withdrawal", edit(func(h *taskv1.StandingHandraiseV1) { h.Profiles, h.FreeSlotCount = nil, 0 })},
		{"nil", func(*env, cortex) *taskv1.StandingHandraiseV1 { return nil }},
		{"schema version", edit(func(h *taskv1.StandingHandraiseV1) { h.SchemaVersion = 2 })},
		{"wrong chain", edit(func(h *taskv1.StandingHandraiseV1) { h.ChainId = "other-chain" })},
		{"other builder", edit(func(h *taskv1.StandingHandraiseV1) { h.BuilderAddress = other })},
		{"other operator", edit(func(h *taskv1.StandingHandraiseV1) { h.Member.OperatorAddress = other })},
		{"expiry before issue", edit(func(h *taskv1.StandingHandraiseV1) { h.ExpiryHeight = 100 })},
		{"no authorization nonce", edit(func(h *taskv1.StandingHandraiseV1) { h.ServiceAuthorizationNonce = 0 })},
		{"slots without profiles", edit(func(h *taskv1.StandingHandraiseV1) { h.Profiles = nil })},
		{"unsorted profiles", edit(func(h *taskv1.StandingHandraiseV1) { h.Profiles = append(h.Profiles, testProfile()) })},
		{"short signature", func(e *env, c cortex) *taskv1.StandingHandraiseV1 {
			h := e.handraise(c, 101, 2)
			h.ServiceSignature = h.ServiceSignature[:10]
			return h
		}},
		{"bad model id", func(e *env, c cortex) *taskv1.StandingHandraiseV1 {
			h := e.handraise(c, 101, 2)
			h.Profiles[0].ModelId = []byte{1}
			return h
		}},
		{"expired", with(func(e *env, _ cortex) { e.height.set(152) })},
		{"ahead, held", with(func(e *env, _ cortex) { e.height.set(97) })},
		{"ahead, too far to hold", with(func(e *env, _ cortex) { e.height.set(10) })},
		{"at the height tolerance", with(func(e *env, _ cortex) { e.height.set(98) })},
		{"replayed order", func(e *env, c cortex) *taskv1.StandingHandraiseV1 { return e.handraise(c, 99, 9) }},
		{"re-signed too fast", with(func(e *env, _ cortex) { e.clock.advance(50*time.Millisecond - time.Second) })},
		{"no service key", with(func(e *env, c cortex) { delete(e.keys.cortex, c.operator()) })},
		{"key read failed", with(func(e *env, _ cortex) { e.keys.err = errors.New("down") })},
		{"old authorization nonce", edit(func(h *taskv1.StandingHandraiseV1) { h.ServiceAuthorizationNonce = 2 })},
		{"forged signature", func(e *env, c cortex) *taskv1.StandingHandraiseV1 {
			return signHandraise(e.t, newSigner(e.t, 0x77), e.handraise(c, 101, 2))
		}},
		{"not in the pool", with(func(e *env, c cortex) { e.pool.members[c.operator()] = false })},
		{"bad pool row", with(func(e *env, _ cortex) { e.pool.err = fmt.Errorf("%w: no inputs", ErrInvalidSnapshot) })},
		{"locked to the Verifier role", with(func(e *env, _ cortex) { e.pool.err = fmt.Errorf("%w: op", ErrVerifierLocked) })},
		{"pool read failed", with(func(e *env, _ cortex) { e.pool.err = errors.New("down") })},
		{"no fresh support", with(func(e *env, c cortex) { e.pool.support[c.operator()] = nil })},
		{"support read failed", with(func(e *env, _ cortex) { e.pool.supportErr = errors.New("down") })},
		{"height read failed", with(func(e *env, _ cortex) { e.height.err = errors.New("down") })},
	}
	codes := []struct {
		name string
		err  error
	}{
		{"invalid", ErrInvalid}, {"not-eligible", ErrNotEligible}, {"ahead", ErrAhead},
		{"chain-unavailable", ErrChainUnavailable}, {"storage", ErrStorage},
		{"invalid-snapshot", ErrInvalidSnapshot}, {"verifier-locked", ErrVerifierLocked},
	}
	var out strings.Builder
	for _, s := range steps {
		e := newEnv(t)
		c := e.addCortex(0x11, 4)
		if err := e.reg.Accept(t.Context(), c.operator(), e.handraise(c, 100, 1)); err != nil {
			t.Fatal(err)
		}
		e.clock.advance(time.Second)
		err := e.reg.Accept(t.Context(), c.operator(), s.run(e, c))
		seen(s.name, err)
		var is []string
		for _, code := range codes {
			if errors.Is(err, code.err) {
				is = append(is, code.name)
			}
		}
		e.reg.mu.Lock()
		current := "none"
		if h, ok := e.reg.current[c.operator()]; ok {
			current = fmt.Sprintf("(%d, %d)", h.msg.GetIssuedHeight(), h.msg.GetHandraiseNonce())
		}
		mark := e.reg.watermark[c.operator()]
		fmt.Fprintf(&out, "%s\n  error: %v\n  codes: %s\n  traces %d, held %d, current %s, watermark (%d, %d)\n", s.name, err,
			strings.Join(is, " "), len(e.reg.invalid), len(e.reg.ahead[c.operator()]), current, mark.issued, mark.nonce)
		e.reg.mu.Unlock()
	}
	return out.String()
}

// The golden file was written by the tree before refusals had kinds: naming them changed no verdict,
// no error text and no trace.
func TestVerdictsAreUnchanged(t *testing.T) {
	got := verdicts(t, func(string, error) {})
	const file = "testdata/verdicts.golden"
	if *writeVerdicts {
		if err := os.MkdirAll("testdata", 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(file, []byte(got), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	want, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	if got != string(want) {
		t.Fatalf("verdicts changed:\n%s\nwant:\n%s", got, want)
	}
}
