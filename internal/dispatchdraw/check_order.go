package dispatchdraw

import (
	"context"
	"fmt"
	"slices"

	"github.com/TrueOpen/wire/dispatch"
	"google.golang.org/protobuf/proto"

	hubv1 "github.com/TrueOpen/nexus/gen/trueopen/hub/v1"
)

// DrawCheck draws the check order of the chain's admission check: Draw over the operators in
// waiting, the Workers that asked for a check of the profile's model, instead of the pool of the
// profile. Such a Worker has no weight yet, so all of them are drawn with the same one. Whatever
// else than the check keeps a Worker out of the pool keeps it out here, and so does a weight: a
// Worker that is in the pool of this epoch still gets ordinary orders.
func (d *Drawer) DrawCheck(ctx context.Context, sessionID [32]byte, sequence, earliestSubmitHeight uint64, profile Profile, maxAttempts uint32, waiting []string) (*Draw, error) {
	ep, err := d.epochs.EpochOf(ctx, earliestSubmitHeight)
	if err != nil {
		return nil, fmt.Errorf("epoch of height %d: %w", earliestSubmitHeight, err)
	}
	proof, err := d.keys.Prove(ctx, d.chainID, ep, sessionID, sequence)
	if err != nil {
		return nil, err
	}
	pool, err := buildCheckPool(ctx, d.pools.src, ep, profile, waiting)
	if err != nil {
		return nil, err
	}
	drawn, err := pool.Draw(d.chainID, proof.Output, maxAttempts)
	if err != nil {
		return nil, err
	}
	return &Draw{Epoch: ep, VRF: proof, Pool: pool, Drawn: drawn}, nil
}

func buildCheckPool(ctx context.Context, src PoolSource, ep Epoch, profile Profile, waiting []string) (*Pool, error) {
	listed, err := src.SnapshotMembers(ctx, ep.SnapshotID)
	if err != nil {
		return nil, fmt.Errorf("read candidate pool snapshot %x: %w", ep.SnapshotID, err)
	}
	// A Worker that registered after the snapshot was taken is not listed and waits for the next.
	listed = slices.DeleteFunc(slices.Clone(listed), func(m *hubv1.CandidatePoolMemberViewV1) bool {
		return !slices.Contains(waiting, m.GetOperatorAddress())
	})
	pool := &Pool{
		Epoch: ep, Profile: profile, Listed: len(listed),
		Excluded: map[string]int{}, byOperator: map[string]int{}, stakedBySlot: map[uint32]bool{},
	}
	for i, read := range readMembers(ctx, src, ep.SnapshotID, listed, profile, poolReadConcurrency) {
		m := listed[i]
		if read.err != nil {
			return nil, fmt.Errorf("read candidate pool member %s: %w", m.GetOperatorAddress(), read.err)
		}
		if !read.view.GetInPool() || read.view.GetSlot() != m.GetCandidateSlot() || read.view.GetSlotVersion() != m.GetSlotVersion() {
			return nil, fmt.Errorf("candidate pool member %s: snapshot views disagree on its slot", m.GetOperatorAddress())
		}
		excluded, err := checkExclusion(ep, read.view, profile)
		if err != nil {
			return nil, fmt.Errorf("candidate pool member %s: %w", m.GetOperatorAddress(), err)
		}
		if excluded != "" {
			pool.Excluded[excluded]++
			continue
		}
		pool.byOperator[m.GetOperatorAddress()] = len(pool.Members)
		pool.stakedBySlot[m.GetCandidateSlot()] = !ep.StakelessAdmission || read.view.GetWeightInputs().GetStaked()
		pool.Members = append(pool.Members, dispatch.RosterMember{
			Slot: m.GetCandidateSlot(), SlotVersion: m.GetSlotVersion(), OperatorAddress: m.GetOperatorAddress(), CandidateWeight: 1,
		})
	}
	return pool, nil
}

// checkExclusion is profileExclusion as if the Worker had passed the check, which is all that the
// frozen inference capability of a waiting Worker lacks.
func checkExclusion(ep Epoch, view *hubv1.CandidatePoolSnapshotMemberViewV1, profile Profile) (string, error) {
	if view.GetWeightInputs() == nil {
		return "", fmt.Errorf("%w: in-pool member without weight inputs", ErrInvalidSnapshot)
	}
	if view.GetCandidateWeight() != 0 {
		return "in the pool already", nil
	}
	in := proto.Clone(view.GetWeightInputs()).(*hubv1.CandidateWeightInputsV1)
	entry, err := profileEntry(in, profile)
	if err != nil {
		return "", err
	}
	if entry != nil {
		entry.InferenceCapable = true
	}
	_, failed, err := profileExclusion(ep, view, in, profile)
	return failed, err
}
