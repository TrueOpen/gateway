package dispatcher

import (
	"bufio"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"strconv"
	"testing"

	"github.com/TrueOpen/wire/dispatch"
	"google.golang.org/protobuf/proto"

	taskv1 "github.com/TrueOpen/nexus/gen/trueopen/task/v1"
	"github.com/TrueOpen/nexus/internal/dispatchdraw"
	"github.com/TrueOpen/nexus/internal/wirefixture"
)

type walkRound struct {
	Rule   uint32
	Roster []uint32
	Asks   [][2]uint32
}

type walkCase struct {
	Order    []uint32
	Rule     uint32
	MaxSkips uint32
	Rounds   []walkRound
}

// randomWalk walks one order until a member accepts, with a random roster in every round. The
// next member, the skip bound and the members left are the dispatcher's own.
func randomWalk(rng *rand.Rand) (walkCase, bool) {
	n := 2 + rng.IntN(11)
	members := make([]dispatch.RosterMember, n)
	c := walkCase{MaxSkips: 8}
	for i, slot := range rng.Perm(n) {
		members[i] = dispatch.RosterMember{Slot: uint32(slot), SlotVersion: 1, OperatorAddress: fmt.Sprintf("op%d", slot), CandidateWeight: 1}
		c.Order = append(c.Order, uint32(slot))
	}
	draw := &dispatchdraw.Order{Members: members}
	st := &orderState{Members: members}
	cross := rng.IntN(4) // the resend from which the order is past the activation height
	for resend := 0; ; resend++ {
		if resend > 12 {
			return c, false
		}
		st.WalkFromStart = resend >= cross
		if resend > 0 {
			if st.skipped(st.WalkFromStart) > c.MaxSkips || !st.membersLeft(st.WalkFromStart) {
				return c, false
			}
			if st.WalkFromStart {
				st.Cursor = 0
			}
		}
		pool := &dispatchdraw.Pool{}
		round := walkRound{Rule: walkRule(st, true)}
		up := rng.Float64()
		for _, m := range members {
			if rng.Float64() < up {
				pool.Members = append(pool.Members, m)
				round.Roster = append(round.Roster, m.Slot)
			}
		}
		roster := dispatchdraw.PoolRoster(pool)
		st.Rounds = append(st.Rounds, roundState{Number: uint32(len(c.Rounds))})
		stop := rng.IntN(6)
		for asks := 0; asks < stop; asks++ {
			if st.skipped(st.WalkFromStart) > c.MaxSkips {
				return c, false
			}
			cand, ok := nextUntried(draw, roster, st.Cursor, st)
			if !ok {
				break
			}
			outcome := outcomeTimeout
			switch rng.IntN(5) {
			case 0:
				outcome = outcomeAccepted
			case 1:
				outcome = outcomeVoided
			case 2:
				outcome = outcomeRejected
			}
			r := &st.Rounds[len(st.Rounds)-1]
			r.Attempts = append(r.Attempts, attemptState{Rank: cand.Rank, Outcome: outcome})
			round.Asks = append(round.Asks, [2]uint32{cand.Rank, uint32(outcome)})
			st.Cursor = cand.Rank + 1
			if outcome == outcomeAccepted {
				c.Rounds, c.Rule = append(c.Rounds, round), walkRule(st, true)
				return c, st.skipped(st.WalkFromStart) <= c.MaxSkips
			}
			if outcome == outcomeVoided {
				break
			}
			st.Skips++
		}
		if len(round.Asks) == 0 {
			st.Rounds = st.Rounds[:len(st.Rounds)-1] // a round is stored with its first ticket
			continue
		}
		c.Rounds = append(c.Rounds, round)
	}
}

// TestWriteWalks writes WALKS_N random walks to WALKS for the chain's check of them.
func TestWriteWalks(t *testing.T) {
	path := os.Getenv("WALKS")
	if path == "" {
		t.Skip("WALKS is not set")
	}
	want, _ := strconv.Atoi(os.Getenv("WALKS_N"))
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	w := bufio.NewWriter(f)
	defer w.Flush()
	enc := json.NewEncoder(w)
	rng := rand.New(rand.NewPCG(1, 2))
	for n := 0; n < want; {
		if c, ok := randomWalk(rng); ok {
			if err := enc.Encode(c); err != nil {
				t.Fatal(err)
			}
			n++
		}
	}
}

func (e *env) setWalkHeight(height uint64) {
	e.d.SetParams(Params{MaxSkips: 10, Sticky: e.params.Sticky, MaxRosterBytes: testRosterCap, MaxDrawAttempts: 64, FullWalkHeight: height})
}

// From the height on, an order sent again starts at rank 0 and asks the members the round before did
// not ask, whatever their rank. Before it, the order goes on after the last rank.
func TestResendWalksFromRankZeroFromTheHeightOn(t *testing.T) {
	for _, tc := range []struct {
		height uint64
		back   bool
	}{{0, false}, {testESH + 1, false}, {testESH, true}, {1, true}} {
		t.Run(fmt.Sprint(tc.height), func(t *testing.T) {
			e := newEnv(t)
			e.setWalkHeight(tc.height)
			s := e.session(0xaa, 0)
			e.handraises.setRoot(0xd2, 2, op1) // rank 1; ranks 0 and 2 are busy
			e.dispatch(e.order(s, 0, 1))
			if op := e.reject(); op != op1 {
				t.Fatalf("round 0 asked %s", op)
			}
			var exhausted *dispatchdraw.EpochExhaustedError
			failed := e.observer.snapshot().failed
			if len(failed) != 1 || !errors.Is(failed[0], dispatchdraw.ErrNoCapacity) || errors.As(failed[0], &exhausted) == tc.back {
				t.Fatalf("round 0 failed as %v", failed)
			}
			e.handraises.setRoot(0xd3, 2, op7) // rank 0
			again := e.order(s, 0, 2)
			if err := e.d.Probe(context.Background(), again); tc.back && err != nil {
				t.Fatalf("probe = %v", err)
			}
			e.dispatch(again)
			if !tc.back {
				if n := len(e.streams.offers()); n != 1 {
					t.Fatalf("%d offers, want 1", n)
				}
				return
			}
			op, ticket, _ := e.lastOffer()
			if op != op7 || ticket.GetRank() != 0 || ticket.GetDispatchRound() != 1 {
				t.Fatalf("round 1 asked %s: %v", op, ticket)
			}
			e.accept()
			if rule := e.onlyBundle().Entry.GetRecord().GetWalkRule(); rule != walkRuleFromStart {
				t.Fatalf("walk_rule = %d", rule)
			}
		})
	}
}

// Once every member was asked, the order waits for the next epoch under the later rule too.
func TestEveryMemberAskedWaitsForTheNextEpoch(t *testing.T) {
	e := newEnv(t)
	e.setWalkHeight(1)
	s := e.session(0xaa, 0)
	for i, op := range []string{op3, op1, op7} {
		e.handraises.setRoot(byte(0xd2+i), 2, op)
		o := e.order(s, 0, byte(i+1))
		if err := e.d.Probe(context.Background(), o); err != nil {
			t.Fatal(err)
		}
		e.dispatch(o)
		if asked := e.reject(); asked != op {
			t.Fatalf("round %d asked %s", i, asked)
		}
	}
	var exhausted *dispatchdraw.EpochExhaustedError
	failed := e.observer.snapshot().failed
	if !errors.As(failed[len(failed)-1], &exhausted) || exhausted.RetryHeight != nextEpoch.ReferenceHeight {
		t.Fatalf("failed = %v", failed)
	}
	if err := e.d.Probe(context.Background(), e.order(s, 0, 9)); !errors.As(err, &exhausted) {
		t.Fatalf("probe = %v", err)
	}
}

// A record states the later rule whenever its order is under it, and the earlier one only when the
// operator says the chain knows the field.
func TestRecordStatesTheWalkRule(t *testing.T) {
	for _, tc := range []struct {
		height uint64
		state  bool
		want   uint32
	}{{0, false, 0}, {testESH + 1, false, 0}, {0, true, 1}, {testESH + 1, true, 1}, {testESH, false, 2}, {testESH, true, 2}} {
		e := newEnv(t)
		e.d.cfg.Dispatch.StateWalkRule = tc.state
		e.setWalkHeight(tc.height)
		e.dispatch(e.order(e.session(0xaa, 0), 0, 1))
		e.accept()
		if rule := e.onlyBundle().Entry.GetRecord().GetWalkRule(); rule != tc.want {
			t.Fatalf("height %d, state_walk_rule %t: walk_rule = %d, want %d", tc.height, tc.state, rule, tc.want)
		}
	}
}

// A record with walk_rule signs the digest of the wire vector.
func TestRecordWalkRuleVector(t *testing.T) {
	v := wirefixture.Load(t, dispatchVectors).Vector(t, "task_v1_dispatchrecordv1_with_walk_rule", 0)
	v.CheckPreimage(t)
	var signed signedVector
	if err := json.Unmarshal(v.Raw, &signed); err != nil {
		t.Fatal(err)
	}
	raw, err := hex.DecodeString(signed.ProtobufHex)
	if err != nil {
		t.Fatal(err)
	}
	var record taskv1.DispatchRecordV1
	if err := proto.Unmarshal(raw, &record); err != nil || record.GetWalkRule() != walkRuleFromStart {
		t.Fatalf("walk_rule %d, %v", record.GetWalkRule(), err)
	}
	encoded, err := proto.MarshalOptions{Deterministic: true}.Marshal(&record)
	if err != nil {
		t.Fatal(err)
	}
	digest, err := dispatch.SigningDigest("task.v1.DispatchRecordV1", encoded)
	if err != nil || digest != v.Digest(t) {
		t.Fatalf("digest = %x, %v", digest, err)
	}
}
