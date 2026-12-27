package ops

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/TrueOpen/nexus/internal/opsmetrics"
)

func TestIntakeStartsClosedAndKeepsTheLastValue(t *testing.T) {
	path := filepath.Join(t.TempDir(), "intake")
	metrics := opsmetrics.New()
	i := NewIntake(path, metrics, nil)
	if !i.Closed() {
		t.Fatal("open without a file")
	}
	for _, step := range []struct {
		content string // "-" removes the file
		closed  bool
	}{
		{"yes", true}, {"", true}, {"open\n", false}, {"-", false}, {"OPEN", false}, {"closed\n", true}, {"-", true}, {"", true}, {"open", false},
	} {
		if step.content == "-" {
			if err := os.Remove(path); err != nil {
				t.Fatal(err)
			}
		} else if err := os.WriteFile(path, []byte(step.content), 0o600); err != nil {
			t.Fatal(err)
		}
		i.read()
		if i.Closed() != step.closed {
			t.Fatalf("after %q: closed = %v", step.content, i.Closed())
		}
	}
	if got := metrics.Snapshot().Counters[opsmetrics.CounterIntakeChanges]; !reflect.DeepEqual(got, map[string]uint64{"open": 2, "closed": 1}) {
		t.Fatalf("changes = %v", got)
	}
	if NewIntake(path, nil, nil).Closed() {
		t.Fatal("a start with an open file is closed")
	}
	if NewIntake("", nil, nil).Closed() {
		t.Fatal("no switch must be open")
	}
}

// The switch refuses new work like a drain, is named on its own, and a drain that ends does not
// open it.
func TestIntakeAndDrainAreIndependent(t *testing.T) {
	f := &fixture{t: t, dir: t.TempDir(), intakeFile: filepath.Join(t.TempDir(), "intake")}
	f.store = newFixture(t).store
	f.open()
	ctx := context.Background()
	expect := func(step string, refused bool, intake string, failing ...any) {
		t.Helper()
		f.m.Tick(ctx)
		code, body := f.readyz()
		if got, _ := body["failing"].([]any); f.drain.Draining() != refused || (code == http.StatusOK) == refused || !reflect.DeepEqual(got, failing) {
			t.Fatalf("%s: refused %v, readyz %d %v", step, f.drain.Draining(), code, body)
		}
		if s := f.status(); s.Intake != intake || refused == (s.Drain.Phase == "SERVING") {
			t.Fatalf("%s: status intake %q phase %s", step, s.Intake, s.Drain.Phase)
		}
	}
	request := func(r string) {
		t.Helper()
		if err := WriteDrainRequest(f.dir, r); err != nil {
			t.Fatal(err)
		}
	}
	set := func(v string) {
		t.Helper()
		if err := os.WriteFile(f.intakeFile, []byte(v), 0o600); err != nil {
			t.Fatal(err)
		}
		f.m.cfg.Intake.read()
	}
	expect("start", true, "closed", "intake")
	request(DrainEnd)
	expect("a drain end does not open it", true, "closed", "intake")
	set("open")
	expect("open", false, "open")
	request(DrainBegin)
	expect("drain", true, "open", "drain")
	set("closed")
	expect("both", true, "closed", "drain", "intake")
	request(DrainEnd)
	expect("only the switch", true, "closed", "intake")
	set("open")
	expect("open again", false, "open")
}

func TestTheRunningMonitorFollowsTheSwitch(t *testing.T) {
	f := &fixture{t: t, dir: t.TempDir(), store: newFixture(t).store, intakeFile: filepath.Join(t.TempDir(), "intake")}
	f.open()
	if err := f.m.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.m.Stop(context.Background()) }()
	if err := os.WriteFile(f.intakeFile, []byte("open"), 0o600); err != nil {
		t.Fatal(err)
	}
	for end := time.Now().Add(10 * time.Second); f.drain.Draining(); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("still closed")
		}
	}
}
