package auditmat

import (
	"bytes"
	"context"
	"encoding/hex"
	"testing"

	"connectrpc.com/connect"

	nexusv1 "github.com/TrueOpen/nexus/gen/trueopen/nexus/v1"
	taskv1 "github.com/TrueOpen/nexus/gen/trueopen/task/v1"
	"github.com/TrueOpen/nexus/internal/servicekey"
)

type commitRig struct {
	*authRig
	task   []byte
	bundle []byte
	fp     []byte
}

func newCommitRig(t *testing.T) *commitRig {
	r := newAuthRig(t)
	st, err := OpenStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	r.svc = New(Config{ChainID: "c4-chain", BuilderOperator: builderOp, Now: r.svc.cfg.Now}, r.chain, r.keys, nil, nil, nil, st, nil, nil, nil)
	c := &commitRig{authRig: r, task: bytes.Repeat([]byte{1}, 32), bundle: bytes.Repeat([]byte{2}, 32), fp: bytes.Repeat([]byte{3}, 32)}
	view := lockedView(c.task, taskv1.V1MaterialPhaseV1_V1_MATERIAL_PHASE_V1_AWAITING_UPLOAD, nil)
	view.Material.Worker = workerOp
	view.Panel = &taskv1.V1PanelAssignmentState{Judge: &taskv1.V1JudgeSnapshotV1{MaterialCheckVersion: 1}}
	r.chain.views[hex.EncodeToString(c.task)] = view
	return c
}

func (c *commitRig) commitment(t *testing.T, mutate func(*taskv1.WorkerMaterialCommitmentV1)) *taskv1.WorkerMaterialCommitmentV1 {
	m := &taskv1.WorkerMaterialCommitmentV1{SchemaVersion: 1, ChainId: "c4-chain", TaskId: c.task, WorkerOperatorAddress: workerOp,
		MaterialBundleHash: c.bundle, MaterialSizeBytes: 100, AuditKeyFingerprint: c.fp, ServiceAuthorizationNonce: 3}
	if mutate != nil {
		mutate(m)
	}
	m.ServiceSignature = sign(t, c.worker, "task.v1.WorkerMaterialCommitmentV1", m)
	return m
}

func (c *commitRig) submit(m *taskv1.WorkerMaterialCommitmentV1) error {
	_, err := c.svc.SubmitMaterialCommitment(context.Background(), connect.NewRequest(&nexusv1.SubmitMaterialCommitmentRequestV1{Commitment: m}))
	return err
}

// enqueue records a copy with its attestation, as after a replica.
func (c *commitRig) enqueue(t *testing.T) {
	t.Helper()
	e := c.entry()
	if err := c.svc.store.PutCopy(Record{TaskID: e.TaskID, BundleHash: e.BundleHash}, &e); err != nil {
		t.Fatal(err)
	}
}

func (c *commitRig) entry() OutboxEntry {
	return OutboxEntry{TaskID: hex.EncodeToString(c.task), BundleHash: hex.EncodeToString(c.bundle), SizeBytes: 100,
		KeyFingerprint: hex.EncodeToString(c.fp), LockedAtHeight: 90}
}

func TestCommitmentIsCheckedAndOnePerTask(t *testing.T) {
	c := newCommitRig(t)
	forged := c.commitment(t, nil)
	forged.MaterialSizeBytes++
	if err := c.submit(forged); connect.CodeOf(err) != connect.CodeUnauthenticated {
		t.Fatalf("a changed commitment: %v", err)
	}
	if err := c.submit(c.commitment(t, func(m *taskv1.WorkerMaterialCommitmentV1) { m.ChainId = "other" })); err == nil {
		t.Fatal("another chain's commitment was taken")
	}
	good := c.commitment(t, nil)
	for i := 0; i < 2; i++ {
		if err := c.submit(good); err != nil {
			t.Fatal(err)
		}
	}
	other := c.commitment(t, func(m *taskv1.WorkerMaterialCommitmentV1) { m.MaterialBundleHash = bytes.Repeat([]byte{9}, 32) })
	if err := c.submit(other); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("a second bundle: %v", err)
	}
	// A rotated key signs the same bundle again.
	c.keys.keys[workerOp] = servicekey.Key{Signer: c.worker, Nonce: 4}
	if err := c.submit(c.commitment(t, func(m *taskv1.WorkerMaterialCommitmentV1) { m.ServiceAuthorizationNonce = 4 })); err != nil {
		t.Fatal(err)
	}
	if got, _, _ := c.svc.store.Commitment(hex.EncodeToString(c.task)); got.Nonce != 4 {
		t.Fatalf("stored nonce %d", got.Nonce)
	}
	// It goes with the audit.
	c.chain.view(c.task).Conclusion = taskv1.AuditConclusionV1(1)
	if _, err := c.svc.Cleanup(context.Background(), 0); err != nil {
		t.Fatal(err)
	}
	if _, found, _ := c.svc.store.Commitment(hex.EncodeToString(c.task)); found {
		t.Fatal("the commitment outlived the audit")
	}
	if err := c.submit(good); err == nil {
		t.Fatal("a commitment to a concluded audit was taken")
	}
}

func TestOutboxCarriesTheCommitmentAndEveryHolderAttests(t *testing.T) {
	c := newCommitRig(t)
	ctx, att := context.Background(), &fakeAttester{}
	c.enqueue(t)
	flush := func(height uint64) int {
		c.chain.setHeight(height)
		n, err := c.svc.FlushOutbox(ctx, att)
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	// Without a commitment it is sent once (a task of rule 0) and then rarely.
	if n := flush(100); n != 1 || len(att.attests[0].Items[0].WorkerServiceSignature) != 0 {
		t.Fatalf("sent %d", n)
	}
	if n := flush(150); n != 0 {
		t.Fatal("a receipt without a commitment was resent at the ordinary pace")
	}
	m := c.commitment(t, nil)
	if err := c.submit(m); err != nil {
		t.Fatal(err)
	}
	if n := flush(151); n != 1 || !bytes.Equal(att.attests[1].Items[0].WorkerServiceSignature, m.ServiceSignature) || att.attests[1].Items[0].WorkerServiceAuthorizationNonce != 3 {
		t.Fatalf("the commitment is missing: %v", att.attests[1])
	}

	// Another Task Builder locked it: this one still attests its copy.
	lock := c.chain.view(c.task).Material
	lock.Phase, lock.BundleHash, lock.SizeBytes, lock.KeyFingerprint = taskv1.V1MaterialPhaseV1_V1_MATERIAL_PHASE_V1_LOCKED, c.bundle, 100, c.fp
	lock.HolderBuilder, lock.HolderBuilders = "other", []string{"other"}
	if HoldsLock(lock, builderOp) || !HoldsLock(lock, "other") {
		t.Fatal("holders misread")
	}
	if n := flush(170); n != 1 {
		t.Fatal("a second holder did not attest")
	}
	lock.HolderBuilders = append(lock.HolderBuilders, builderOp)
	if n := flush(190); n != 0 {
		t.Fatal("resent after the chain listed the holder")
	}
	if entries, _ := c.svc.store.Outbox(0); len(entries) != 0 {
		t.Fatalf("%d entries left", len(entries))
	}
}

// The new fields are never sent for a task sampled under rule 0.
func TestOutboxOmitsTheCommitmentUnderRuleZero(t *testing.T) {
	c := newCommitRig(t)
	c.chain.view(c.task).Panel.Judge.MaterialCheckVersion = 0
	if err := c.submit(c.commitment(t, nil)); err != nil {
		t.Fatal(err)
	}
	c.enqueue(t)
	att := &fakeAttester{}
	if n, err := c.svc.FlushOutbox(context.Background(), att); err != nil || n != 1 {
		t.Fatalf("%d %v", n, err)
	}
	if item := att.attests[0].Items[0]; item.WorkerServiceSignature != nil || item.WorkerServiceAuthorizationNonce != 0 {
		t.Fatal("the commitment was sent")
	}
}

// A rechecked order has no panel until its material is locked. The commitment
// goes with the receipt all the same, also when it arrives after the receipt.
func TestOutboxCarriesTheCommitmentOfARecheckedOrder(t *testing.T) {
	c := newCommitRig(t)
	c.chain.view(c.task).Panel = nil
	c.enqueue(t)
	ctx, att := context.Background(), &fakeAttester{}
	flush := func(height uint64) int {
		c.chain.setHeight(height)
		n, err := c.svc.FlushOutbox(ctx, att)
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	if n := flush(100); n != 1 || att.attests[0].Items[0].WorkerServiceSignature != nil {
		t.Fatalf("without a commitment: sent %d", n)
	}
	m := c.commitment(t, nil)
	if err := c.submit(m); err != nil {
		t.Fatal(err)
	}
	if n := flush(100 + OutboxResendAfter); n != 1 {
		t.Fatalf("with the commitment: sent %d", n)
	}
	if item := att.attests[1].Items[0]; !bytes.Equal(item.WorkerServiceSignature, m.ServiceSignature) || item.WorkerServiceAuthorizationNonce != 3 {
		t.Fatal("the commitment is missing")
	}
	lock := c.chain.view(c.task).Material
	lock.Phase, lock.BundleHash, lock.SizeBytes, lock.KeyFingerprint = taskv1.V1MaterialPhaseV1_V1_MATERIAL_PHASE_V1_LOCKED, c.bundle, 100, c.fp
	lock.HolderBuilder, lock.HolderBuilders = builderOp, []string{builderOp}
	if n := flush(130); n != 0 {
		t.Fatal("sent again after the lock")
	}
	if entries, _ := c.svc.store.Outbox(0); len(entries) != 0 {
		t.Fatalf("%d entries left", len(entries))
	}
}
