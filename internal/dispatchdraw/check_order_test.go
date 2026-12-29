package dispatchdraw

import (
	"context"
	"crypto/ed25519"
	"errors"
	"reflect"
	"testing"
)

// waitingPoolSource is the vector pool with every member still waiting for its check: no
// inference capability and no weight.
func waitingPoolSource() *fakePoolSource {
	src := vectorPoolSource()
	for _, m := range src.members {
		v, zero := m.views[vectorProfile], uint64(0)
		v.CandidateWeight, v.WeightInputs.InferenceCapable, v.WeightInputs.Profiles[0].InferenceCapable = &zero, false, false
	}
	return src
}

func TestDrawCheckDrawsWaitingWorkersOnly(t *testing.T) {
	ctx := context.Background()
	key := testKey(5)
	drawer := func(src PoolSource) *Drawer {
		keys, err := NewVRFKeys([]ed25519.PrivateKey{key}, registryFor(map[uint64]ed25519.PrivateKey{1: key}))
		if err != nil {
			t.Fatal(err)
		}
		d, err := NewDrawer(vectorChainID, &fakeEpochs{byHeight: map[uint64]Epoch{105: vectorEpoch}}, keys, NewPoolCache(vectorChainID, src))
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	src := waitingPoolSource()
	d := drawer(src)
	session := fill32(0x51)
	if _, err := d.Draw(ctx, session, 3, 105, vectorProfile, 64); !errors.Is(err, ErrNoCapacity) {
		t.Fatalf("an ordinary order over waiting Workers = %v, want no capacity", err)
	}
	draw, err := d.DrawCheck(ctx, session, 3, 105, vectorProfile, 64, []string{vectorOp3, vectorOp7, "trueopen1registeredlater"})
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]uint64{}
	for _, m := range draw.Drawn {
		got[m.OperatorAddress] = m.CandidateWeight
	}
	if !reflect.DeepEqual(got, map[string]uint64{vectorOp3: 1, vectorOp7: 1}) {
		t.Fatalf("drawn = %v", got)
	}
	again, err := d.DrawCheck(ctx, session, 3, 105, vectorProfile, 64, []string{vectorOp7, vectorOp3})
	if err != nil || !reflect.DeepEqual(again.Drawn, draw.Drawn) || again.VRF.Output != draw.VRF.Output {
		t.Fatalf("the same order drawn again = %+v, %v", again, err)
	}
	for _, m := range src.members {
		if m.views[vectorProfile].WeightInputs.Profiles[0].InferenceCapable {
			t.Fatal("the chain's view was changed")
		}
	}

	// What keeps a Worker out besides the check still does, and so does a weight.
	fresh, weight := false, uint64(2)
	src.members[1].views[vectorProfile].ProfileSupportFresh = &fresh
	src.members[1].views[vectorProfile].WeightInputs.Profiles[0].ProfileSupportFresh = false
	src.members[2].views[vectorProfile].CandidateWeight = &weight
	if _, err := d.DrawCheck(ctx, session, 3, 105, vectorProfile, 64, []string{vectorOp3, vectorOp7}); !errors.Is(err, ErrNoCapacity) {
		t.Fatalf("draw = %v, want no capacity", err)
	}
	src.err = errors.New("node unreachable")
	if _, err := d.DrawCheck(ctx, session, 3, 105, vectorProfile, 64, []string{vectorOp1}); err == nil || errors.Is(err, ErrNoCapacity) {
		t.Fatalf("unreadable snapshot = %v", err)
	}
}
