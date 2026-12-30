package auditmat

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"testing"

	"github.com/TrueOpen/wire/auditmaterial"
)

// resolveFacts is how the facts were completed before checkEnvelope: it turns TaskFacts into the facts of auditmaterial.CheckEnvelope.
// Unknown facts are taken from the bundle itself (so that the comparison is
// vacuous); this needs the plaintext, which is opened with key. When the
// envelope cannot be opened or unpacked the returned facts still carry what is
// known and CheckEnvelope reports items 1 or 2 itself. A known output means
// the bundle must carry output.bin (CheckOutputRef stays nil).
func resolveFacts(chainID string, taskID [32]byte, key auditmaterial.Key, envelope []byte, tf TaskFacts) auditmaterial.Facts {
	facts := auditmaterial.Facts{
		ChainID: chainID, TaskID: taskID,
		InputHash: tf.InputHash, InputSize: tf.InputSize,
		OutputHash: tf.OutputHash, OutputSize: tf.OutputSize,
		Evidence: tf.Evidence, MaxPlainBytes: tf.MaxPlainBytes,
	}
	if !tf.OutputKnown {
		facts.CheckOutputRef = func([]byte) error { return nil }
	}
	if tf.InputHashKnown && tf.InputSizeKnown && tf.OutputKnown {
		return facts
	}
	plain, err := auditmaterial.Open(chainID, taskID, key, envelope)
	if err != nil {
		return facts
	}
	maxPlain := tf.MaxPlainBytes
	if maxPlain == 0 {
		maxPlain = auditmaterial.MaxEnvelopeBytes
	}
	bundle, err := auditmaterial.Unpack(plain, maxPlain)
	auditmaterial.ZeroBytes(plain)
	if err != nil {
		return facts
	}
	defer bundle.Zero()
	if input, ok := bundle.Get(auditmaterial.InputName); ok {
		if !tf.InputHashKnown {
			facts.InputHash = sha256.Sum256(input)
		}
		if !tf.InputSizeKnown {
			// The hash, when known, fixes the size.
			facts.InputSize = uint64(len(input))
		}
	}
	if !tf.OutputKnown {
		if output, ok := bundle.Get(auditmaterial.OutputName); ok {
			facts.OutputHash, facts.OutputSize = sha256.Sum256(output), uint64(len(output))
		}
	}
	return facts
}

// checkEnvelope answers every envelope and every set of known facts as auditmaterial.CheckEnvelope
// does with the unknown facts taken from the bundle.
func TestCheckEnvelopeAnswersAsWire(t *testing.T) {
	const chain = "c4-chain"
	task := [32]byte{7}
	key, err := auditmaterial.NewKey()
	if err != nil {
		t.Fatal(err)
	}
	otherKey, err := auditmaterial.NewKey()
	if err != nil {
		t.Fatal(err)
	}
	input, output := []byte("the input"), []byte("the output")
	file := func(name string, data []byte) auditmaterial.File { return auditmaterial.File{Name: name, Data: data} }
	in, out, ref := file(auditmaterial.InputName, input), file(auditmaterial.OutputName, output), file(auditmaterial.OutputRefName, []byte("ref"))
	seal := func(packed []byte) []byte {
		env, err := auditmaterial.Seal(chain, task, key, packed)
		if err != nil {
			t.Fatal(err)
		}
		return env
	}
	envelopes := map[string][]byte{"not a container": seal([]byte("not a container"))}
	for name, files := range map[string][]auditmaterial.File{
		"complete":       {in, out},
		"other input":    {file(auditmaterial.InputName, []byte("another 1")), out},
		"longer input":   {file(auditmaterial.InputName, []byte("the input, longer")), out},
		"no input":       {out},
		"other output":   {in, file(auditmaterial.OutputName, []byte("another ou"))},
		"longer output":  {in, file(auditmaterial.OutputName, []byte("the output, longer"))},
		"no output":      {in},
		"output ref":     {in, ref},
		"output and ref": {in, out, ref},
	} {
		packed, err := auditmaterial.Pack(auditmaterial.Bundle{Files: files})
		if err != nil {
			t.Logf("%s cannot be packed: %v", name, err)
			continue
		}
		envelopes[name] = seal(packed)
	}
	complete := envelopes["complete"]
	flipped := append([]byte(nil), complete...)
	flipped[len(flipped)-1] ^= 1
	envelopes["bad tag"], envelopes["cut short"], envelopes["empty"] = flipped, complete[:len(complete)-1], nil

	errEvidence := errors.New("evidence")
	evidences := map[string]func(auditmaterial.Bundle) (uint32, error){"none": nil}
	for item := uint32(0); item <= 6; item++ {
		evidences[fmt.Sprintf("fails item %d", item)] = func(auditmaterial.Bundle) (uint32, error) { return item, errEvidence }
	}
	evidences["passes"] = func(b auditmaterial.Bundle) (uint32, error) {
		if _, ok := b.Get(auditmaterial.InputName); !ok {
			return 4, errEvidence
		}
		return 4, nil
	}

	seen := map[uint32]int{}
	compare := func(name string, env []byte, key auditmaterial.Key, size uint64, hash [32]byte, tf TaskFacts) {
		t.Helper()
		facts := resolveFacts(chain, task, key, env, tf)
		facts.EnvelopeSize, facts.EnvelopeHash = size, hash
		want := auditmaterial.CheckEnvelope(env, key, facts)
		got := checkEnvelope(chain, task, key, env, size, hash, tf)
		if got.Item != want.Item || fmt.Sprint(got.Err) != fmt.Sprint(want.Err) || len(got.Bundle.Files) != len(want.Bundle.Files) {
			t.Errorf("%s: item %d, %v, %d files; wire says item %d, %v, %d files",
				name, got.Item, got.Err, len(got.Bundle.Files), want.Item, want.Err, len(want.Bundle.Files))
		}
		seen[got.Item]++
	}
	for name, env := range envelopes {
		size, hash := uint64(len(env)), sha256.Sum256(env)
		for evidence, check := range evidences {
			for known := range 8 {
				for _, maxPlain := range []uint64{0, 64} {
					tf := TaskFacts{
						InputHashKnown: known&1 != 0, InputHash: sha256.Sum256(input),
						InputSizeKnown: known&2 != 0, InputSize: uint64(len(input)),
						OutputKnown: known&4 != 0, OutputHash: sha256.Sum256(output), OutputSize: uint64(len(output)),
						Evidence: check, MaxPlainBytes: maxPlain,
					}
					label := fmt.Sprintf("%s, evidence %s, known %03b, max %d", name, evidence, known, maxPlain)
					compare(label, env, key, size, hash, tf)
					compare(label+", other key", env, otherKey, size, hash, tf)
					compare(label+", other size", env, key, size+1, hash, tf)
					compare(label+", other hash", env, key, size, [32]byte{1}, tf)
					tf.InputSize, tf.OutputSize = tf.InputSize+1, tf.OutputSize+1
					compare(label+", other file sizes", env, key, size, hash, tf)
				}
			}
		}
	}
	for item := auditmaterial.ItemPassed; item <= auditmaterial.ItemSteps; item++ {
		if seen[item] == 0 {
			t.Errorf("no case answers item %d", item)
		}
	}
}
