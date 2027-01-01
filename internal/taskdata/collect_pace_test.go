package taskdata

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/TrueOpen/nexus/internal/kv"
)

func TestCollectPaceBoundsItsShareOfTime(t *testing.T) {
	var p collectPace
	t0 := time.Unix(1000, 0)
	if !p.begin(t0) {
		t.Fatal("the first collection must run")
	}
	if p.begin(t0) {
		t.Fatal("a second collection ran beside the first")
	}
	p.end(t0, t0.Add(100*time.Millisecond))
	if p.begin(t0.Add(1900 * time.Millisecond)) {
		t.Fatal("a collection ran before the wait was over")
	}
	if !p.begin(t0.Add(2 * time.Second)) {
		t.Fatal("no collection after the wait")
	}
	p.end(t0.Add(2*time.Second), t0.Add(2*time.Second+collectFloor))
	if !p.begin(t0.Add(2*time.Second + collectFloor)) {
		t.Fatal("a short collection must not hold the next one back")
	}
}

// A blob whose collection was held back goes with the next Sweep; the object is gone at once.
func TestHeldBackBlobGoesWithTheNextSweep(t *testing.T) {
	store, err := NewStore(nil, filepath.Join(t.TempDir(), "objects"), kv.NewMemStore(), testStoreConfig(),
		WithDiskUsage(func(string) (uint64, uint64, error) { return 1 << 30, 0, nil }))
	if err != nil {
		t.Fatal(err)
	}
	body := []byte("abcdefgh")
	object := prepareObject(t, store, testHeader(body), body)
	store.collectPace.notBefore = time.Now().Add(time.Hour)
	if err := store.DeleteObject(context.Background(), object.Key); err != nil {
		t.Fatal(err)
	}
	if meta, err := store.Metadata(context.Background(), object.Key); err != nil || meta.RetentionStatus != RetentionDeleted {
		t.Fatalf("the removed object: %+v, %v", meta.RetentionStatus, err)
	}
	if _, err := os.Stat(store.blobPath(object.SemanticHash)); err != nil {
		t.Fatalf("the collection was not held back: %v", err)
	}
	if err := store.Sweep(context.Background(), 100, &recoveryResolver{}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(store.blobPath(object.SemanticHash)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("blob after the sweep: %v", err)
	}
}
