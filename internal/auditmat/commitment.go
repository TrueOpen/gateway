package auditmat

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"slices"

	"connectrpc.com/connect"
	"github.com/TrueOpen/wire/auditmaterial"
	"github.com/cockroachdb/pebble"

	nexusv1 "github.com/TrueOpen/nexus/gen/trueopen/nexus/v1"
	taskv1 "github.com/TrueOpen/nexus/gen/trueopen/task/v1"
	"github.com/TrueOpen/nexus/internal/servicekey"
)

// The Worker's commitment to its bundle (WorkerMaterialCommitmentV1).
//
// Under material_lock_rule 1 the chain locks only a bundle the winner Worker's
// service key signed for. The Worker hands every selected Task Builder the
// commitment before it confirms the upload; the outbox puts it into the
// MsgBatchAttestMaterialReceipts item. Every Task Builder with a copy attests,
// and the chain lists them as holders. Under rule 0 nothing here is used.

const commitmentPrefix = "c4/commitment/"

// Commitment is the stored form of a Worker's commitment, one per task.
type Commitment struct {
	TaskID         string `json:"task_id"`
	Worker         string `json:"worker"`
	BundleHash     string `json:"bundle_hash"`
	SizeBytes      uint64 `json:"size_bytes"`
	KeyFingerprint string `json:"key_fingerprint"`
	Nonce          uint64 `json:"nonce"`
	Signature      []byte `json:"signature"`
	// Height is when it was stored; the cleanup uses it when the chain no
	// longer knows the task.
	Height uint64 `json:"height"`
}

func (c Commitment) names(bundleHash string, size uint64, fingerprint string) bool {
	return c.BundleHash == bundleHash && c.SizeBytes == size && c.KeyFingerprint == fingerprint
}

// lockedByWorker reports whether a lock was made under material_lock_rule 1.
func lockedByWorker(lock *taskv1.MaterialLockState) bool {
	return lock.GetWorkerRegistered() || len(lock.GetHolderBuilders()) != 0
}

// HoldsLock reports whether the chain records builder as a holder of the
// locked material.
func HoldsLock(lock *taskv1.MaterialLockState, builder string) bool {
	if lockedByWorker(lock) {
		return slices.Contains(lock.GetHolderBuilders(), builder)
	}
	return lock.GetHolderBuilder() == builder
}

// SubmitMaterialCommitment implements the RPC.
func (s *Service) SubmitMaterialCommitment(ctx context.Context, req *connect.Request[nexusv1.SubmitMaterialCommitmentRequestV1]) (*connect.Response[nexusv1.SubmitMaterialCommitmentResponseV1], error) {
	if err := s.acceptCommitment(ctx, req.Msg.GetCommitment()); err != nil {
		return nil, connectErr(err)
	}
	return connect.NewResponse(&nexusv1.SubmitMaterialCommitmentResponseV1{}), nil
}

func (s *Service) acceptCommitment(ctx context.Context, m *taskv1.WorkerMaterialCommitmentV1) error {
	if len(m.GetTaskId()) != 32 || len(m.GetMaterialBundleHash()) != 32 || len(m.GetAuditKeyFingerprint()) != 32 {
		return business(connect.CodeInvalidArgument, "task_id, material_bundle_hash and audit_key_fingerprint must be 32 bytes")
	}
	if m.GetMaterialSizeBytes() == 0 || m.GetMaterialSizeBytes() > s.cfg.MaxBundleBytes {
		return business(connect.CodeInvalidArgument, "INVALID_MATERIAL_BUNDLE: material_size_bytes out of range")
	}
	if m.GetSchemaVersion() != auditmaterial.CommitmentSchemaVersion || m.GetChainId() != s.cfg.ChainID {
		return business(connect.CodeInvalidArgument, "schema_version or chain_id mismatch")
	}
	if err := s.checkAddress("operator address", m.GetWorkerOperatorAddress()); err != nil {
		return err
	}
	c := auditmaterial.Commitment{
		SchemaVersion: m.GetSchemaVersion(), ChainID: m.GetChainId(), WorkerOperatorAddress: m.GetWorkerOperatorAddress(),
		MaterialSizeBytes: m.GetMaterialSizeBytes(), ServiceAuthorizationNonce: m.GetServiceAuthorizationNonce(),
	}
	copy(c.TaskID[:], m.GetTaskId())
	copy(c.MaterialBundleHash[:], m.GetMaterialBundleHash())
	copy(c.AuditKeyFingerprint[:], m.GetAuditKeyFingerprint())
	digest, err := auditmaterial.CommitmentSigningDigest(c)
	if err != nil {
		return business(connect.CodeInvalidArgument, "commitment: %v", err)
	}
	if err := s.keys.VerifyRequest(ctx, servicekey.ParticipantCortex, m.GetWorkerOperatorAddress(), m.GetServiceAuthorizationNonce(), digest, m.GetServiceSignature()); err != nil {
		if errors.Is(err, servicekey.ErrAuthority) && ctx.Err() == nil {
			return internal("service key lookup: %v", err)
		}
		return business(connect.CodeUnauthenticated, "UNAUTHORIZED: %v", err)
	}
	view, err := s.chain.AuditMaterial(ctx, m.GetTaskId())
	if err != nil {
		return s.fault(ctx, "chain view", err)
	}
	lock := view.GetMaterial()
	if lock.GetWorker() != m.GetWorkerOperatorAddress() {
		return business(connect.CodePermissionDenied, "UNAUTHORIZED: caller is not the task's Worker")
	}
	if !view.GetSampled() || view.GetConclusion() != taskv1.AuditConclusionV1_AUDIT_CONCLUSION_V1_UNSPECIFIED {
		return business(connect.CodeFailedPrecondition, "the task has no open audit")
	}
	if lock.GetPhase() == taskv1.V1MaterialPhaseV1_V1_MATERIAL_PHASE_V1_LOCKED && !lockNames(lock, m.GetMaterialBundleHash(), m.GetMaterialSizeBytes()) {
		return business(connect.CodeFailedPrecondition, "the chain locked another bundle")
	}
	if err := s.selected(ctx, m.GetTaskId()); err != nil {
		return err
	}
	next := Commitment{
		TaskID: taskHex(m.GetTaskId()), Worker: m.GetWorkerOperatorAddress(), BundleHash: hex.EncodeToString(m.GetMaterialBundleHash()),
		SizeBytes: m.GetMaterialSizeBytes(), KeyFingerprint: hex.EncodeToString(m.GetAuditKeyFingerprint()),
		Nonce: m.GetServiceAuthorizationNonce(), Signature: bytes.Clone(m.GetServiceSignature()), Height: s.height(ctx),
	}
	stored, err := s.store.PutCommitment(next)
	if err != nil {
		return internal("store: %v", err)
	}
	if !stored {
		return business(connect.CodeFailedPrecondition, "the Worker already committed to another bundle")
	}
	return nil
}

// attachCommitment puts the Worker's commitment into an attestation. It
// reports false when none for this bundle is stored yet.
func (s *Service) attachCommitment(item *taskv1.MaterialReceiptAttestationV1, e OutboxEntry) (bool, error) {
	c, found, err := s.store.Commitment(e.TaskID)
	if err != nil || !found || !c.names(e.BundleHash, e.SizeBytes, e.KeyFingerprint) {
		return false, err
	}
	item.WorkerServiceAuthorizationNonce, item.WorkerServiceSignature = c.Nonce, c.Signature
	return true, nil
}

// copyAttestation is the attestation of a copy of a bundle the chain locked
// under material_lock_rule 1, so that the chain lists this Task Builder as a
// holder; nil when there is nothing to attest.
func (s *Service) copyAttestation(rec Record, lock *taskv1.MaterialLockState) *OutboxEntry {
	if !lockedByWorker(lock) || HoldsLock(lock, s.cfg.BuilderOperator) {
		return nil
	}
	return &OutboxEntry{TaskID: rec.TaskID, BundleHash: rec.BundleHash, SizeBytes: rec.SizeBytes,
		LockedAtHeight: rec.ReceivedHeightHint, KeyFingerprint: rec.KeyFingerprint, EnqueuedUnixMs: s.cfg.Now().UnixMilli()}
}

// sweepCommitments drops the commitments of audits that are over.
func (s *Service) sweepCommitments(ctx context.Context, head, lifecycleCap uint64) {
	rows, err := s.store.Commitments()
	if err != nil {
		s.log.Warn("material commitment sweep", "error", err)
		return
	}
	for _, c := range rows {
		id, _ := hex.DecodeString(c.TaskID)
		view, err := s.chain.AuditMaterial(ctx, id)
		switch {
		case errors.Is(err, ErrNotFound):
			if head <= c.Height+lifecycleCap {
				continue
			}
		case err != nil:
			continue
		case auditLive(view, head, lifecycleCap):
			continue
		}
		if err := s.store.DeleteCommitment(c.TaskID); err != nil {
			s.log.Warn("material commitment sweep", "task", c.TaskID, "error", err)
		}
	}
}

// ---- store ------------------------------------------------------------------

// Commitment returns the Worker's commitment of a task.
func (s *Store) Commitment(taskHex string) (Commitment, bool, error) {
	value, closer, err := s.db.Get([]byte(commitmentPrefix + taskHex))
	if errors.Is(err, pebble.ErrNotFound) {
		return Commitment{}, false, nil
	}
	if err != nil {
		return Commitment{}, false, err
	}
	defer closer.Close()
	var c Commitment
	return c, true, json.Unmarshal(value, &c)
}

// PutCommitment stores a commitment (synced) unless the task holds one to
// another bundle; a later one to the same bundle replaces it (a rotated key).
func (s *Store) PutCommitment(c Commitment) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	have, found, err := s.Commitment(c.TaskID)
	if err != nil {
		return false, err
	}
	if found && !have.names(c.BundleHash, c.SizeBytes, c.KeyFingerprint) {
		return false, nil
	}
	if found && have.Nonce >= c.Nonce {
		return true, nil
	}
	value, err := json.Marshal(c)
	if err != nil {
		return false, err
	}
	return true, s.db.Set([]byte(commitmentPrefix+c.TaskID), value, pebble.Sync)
}

// DeleteCommitment drops it (synced).
func (s *Store) DeleteCommitment(taskHex string) error {
	return s.db.Delete([]byte(commitmentPrefix+taskHex), pebble.Sync)
}

// Commitments returns every stored commitment.
func (s *Store) Commitments() ([]Commitment, error) {
	iter, err := s.db.NewIter(&pebble.IterOptions{LowerBound: []byte(commitmentPrefix), UpperBound: []byte(commitmentPrefix + "\xff")})
	if err != nil {
		return nil, err
	}
	defer iter.Close()
	var out []Commitment
	for iter.First(); iter.Valid(); iter.Next() {
		var c Commitment
		if err := json.Unmarshal(iter.Value(), &c); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, iter.Error()
}

// PutCopy records a copy and, unless entry is nil or the bundle has one, its
// attestation, in one write.
func (s *Store) PutCopy(r Record, entry *OutboxEntry) error {
	value, err := json.Marshal(r)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	b := s.db.NewBatch()
	defer b.Close()
	_ = b.Set(matKey(r.TaskID, r.BundleHash), value, nil)
	if entry != nil {
		entries, err := s.outbox(0)
		if err != nil {
			return err
		}
		if !slices.ContainsFunc(entries, func(e OutboxEntry) bool { return e.TaskID == entry.TaskID && e.BundleHash == entry.BundleHash }) {
			if err := s.appendOutbox(b, *entry); err != nil {
				return err
			}
		}
	}
	return b.Commit(pebble.Sync)
}
