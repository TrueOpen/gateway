package auditmat

import (
	"crypto/sha256"
	"errors"
	"fmt"

	"github.com/TrueOpen/wire/auditmaterial"

	sharedv1 "github.com/TrueOpen/nexus/gen/trueopen/shared/v1"
	taskv1 "github.com/TrueOpen/nexus/gen/trueopen/task/v1"
)

// TaskFacts are the order and receipt facts of one task the five checks
// compare a bundle with. A fact is enforced only when it is Known; see
// FactsFromChain for which ones the chain states exactly on which path.
type TaskFacts struct {
	Worker string

	InputHashKnown bool
	InputHash      [32]byte
	InputSizeKnown bool
	InputSize      uint64

	OutputKnown bool
	OutputHash  [32]byte
	OutputSize  uint64

	// Evidence runs check 4 or 5; nil when no evidence check applies.
	Evidence func(auditmaterial.Bundle) (uint32, error)
	// MaxPlainBytes bounds the decompressed bundle.
	MaxPlainBytes uint64
	// Unchecked lists, for the operator log, what the chain does not state
	// exactly for this task and is therefore not compared here.
	Unchecked []string
}

// ChainTask is what the chain states about one task for the five checks.
type ChainTask struct {
	TaskType          sharedv1.TaskType
	AcceptedTaskHash  []byte
	AcceptedInputHash []byte
	// Receipt is the accepted InferReceipt; nil when the chain has none.
	Receipt *taskv1.InferReceiptState
}

// mediaOutput reports whether the task's output_hash is the SHA-256 of the
// delivered file (PNG, MP4 or WAV: wire ANCHOR_DIFFUSION_STEP_SAMPLING_V1.md
// and ANCHOR_SPEECH_GENERATION_V1.md).
func mediaOutput(t sharedv1.TaskType) bool {
	switch t {
	case sharedv1.TaskType_TASK_TYPE_IMAGE_GENERATION, sharedv1.TaskType_TASK_TYPE_VIDEO_GENERATION,
		sharedv1.TaskType_TASK_TYPE_SPEECH_GENERATION:
		return true
	}
	return false
}

// FactsFromChain states the facts the chain fixes exactly (C4 code audit H4):
//
//   - check 2, every task: SHA-256(input.bin) == TaskCoreState.accepted_input_hash.
//     The chain keeps no input size (only TaskOrderV3 carries input_size_bytes
//     and it is not stored); the hash equality fixes the size.
//   - check 3, image / video / speech generation: output.bin is the delivered
//     file, SHA-256 == InferReceipt output_hash and length == output_size_bytes;
//     output.ref is refused (no output bucket exists in V1).
//   - check 4, every task whose receipt requires WORKER_TOKEN_OPENING or
//     WORKER_VALUE_OPENING: the commitments recompute from the bundle's evidence
//     files (see workerEvidence).
//
// Not stated, so not compared here: the bytes of a text / ASR output.bin (its
// output_hash is a stream root over chunk boundaries the bundle does not
// carry; check 4 binds output_hash and output_size_bytes inside the token
// commitment instead), and WORKER_ANCHOR_OPENING step samples (check 5).
func FactsFromChain(chainID string, taskID [32]byte, t ChainTask) TaskFacts {
	f := TaskFacts{}
	if len(t.AcceptedInputHash) == 32 {
		f.InputHashKnown = true
		copy(f.InputHash[:], t.AcceptedInputHash)
	} else {
		f.Unchecked = append(f.Unchecked, "input: chain has no accepted_input_hash")
	}
	r := t.Receipt
	if r == nil {
		f.Unchecked = append(f.Unchecked, "output and evidence: chain has no accepted receipt")
		return f
	}
	f.Worker = r.GetWinnerWorker()
	if mediaOutput(t.TaskType) && len(r.GetOutputHash()) == 32 {
		f.OutputKnown = true
		copy(f.OutputHash[:], r.GetOutputHash())
		f.OutputSize = r.GetOutputSizeBytes()
	} else {
		f.Unchecked = append(f.Unchecked, "output.bin bytes: output_hash is not a file SHA-256 for task type "+t.TaskType.String())
	}
	evidence, unchecked := workerEvidence(chainID, taskID, t.AcceptedTaskHash, r)
	f.Evidence = evidence
	f.Unchecked = append(f.Unchecked, unchecked...)
	return f
}

// checkEnvelope runs the five checks of auditmaterial.CheckEnvelope, in its order and with its item
// numbers, on an envelope that must have the given size and hash. It differs only in the facts that
// are not Known: they are not compared. auditmaterial.Facts cannot leave a fact out, and to take it
// from the bundle first would decrypt and unpack the envelope a second time.
func checkEnvelope(chainID string, taskID [32]byte, key auditmaterial.Key, envelope []byte, size uint64, hash [32]byte, tf TaskFacts) auditmaterial.Result {
	fail := func(item uint32, err error) auditmaterial.Result {
		return auditmaterial.Result{Item: item, Err: err}
	}
	if uint64(len(envelope)) != size {
		return fail(auditmaterial.ItemOuter, fmt.Errorf("envelope is %d bytes, expected %d", len(envelope), size))
	}
	if sha256.Sum256(envelope) != hash {
		return fail(auditmaterial.ItemOuter, errors.New("envelope SHA-256 differs"))
	}
	plain, err := auditmaterial.Open(chainID, taskID, key, envelope)
	if err != nil {
		return fail(auditmaterial.ItemOuter, err)
	}
	maxPlain := tf.MaxPlainBytes
	if maxPlain == 0 {
		maxPlain = auditmaterial.MaxEnvelopeBytes
	}
	bundle, err := auditmaterial.Unpack(plain, maxPlain)
	auditmaterial.ZeroBytes(plain)
	if err != nil {
		return fail(auditmaterial.ItemInput, err)
	}
	if item, err := checkContents(bundle, tf); err != nil {
		bundle.Zero()
		return fail(item, err)
	}
	return auditmaterial.Result{Bundle: bundle}
}

// checkContents runs checks 2 to 5 and returns the item that failed with its error.
func checkContents(bundle auditmaterial.Bundle, tf TaskFacts) (uint32, error) {
	input, ok := bundle.Get(auditmaterial.InputName)
	switch {
	case !ok:
		return auditmaterial.ItemInput, fmt.Errorf("bundle has no %s", auditmaterial.InputName)
	case tf.InputSizeKnown && uint64(len(input)) != tf.InputSize,
		tf.InputHashKnown && sha256.Sum256(input) != tf.InputHash:
		return auditmaterial.ItemInput, fmt.Errorf("%s differs from the order input", auditmaterial.InputName)
	}
	output, hasOutput := bundle.Get(auditmaterial.OutputName)
	_, hasRef := bundle.Get(auditmaterial.OutputRefName)
	switch {
	case hasOutput && hasRef:
		return auditmaterial.ItemOutput, fmt.Errorf("bundle carries both %s and %s", auditmaterial.OutputName, auditmaterial.OutputRefName)
	case !hasOutput && !hasRef:
		return auditmaterial.ItemOutput, fmt.Errorf("bundle has no %s", auditmaterial.OutputName)
	case hasRef && tf.OutputKnown:
		// A known output is the delivered file, which the bundle must carry.
		return auditmaterial.ItemOutput, fmt.Errorf("%s is not accepted for this task", auditmaterial.OutputRefName)
	case hasOutput && tf.OutputKnown && (uint64(len(output)) != tf.OutputSize || sha256.Sum256(output) != tf.OutputHash):
		return auditmaterial.ItemOutput, fmt.Errorf("%s differs from the receipt output", auditmaterial.OutputName)
	}
	if tf.Evidence == nil {
		return auditmaterial.ItemPassed, nil
	}
	item, err := tf.Evidence(bundle)
	if err != nil && item != auditmaterial.ItemTextRoot && item != auditmaterial.ItemSteps {
		return auditmaterial.ItemTextRoot, errors.Join(err, fmt.Errorf("evidence check named item %d", item))
	}
	return item, err
}
