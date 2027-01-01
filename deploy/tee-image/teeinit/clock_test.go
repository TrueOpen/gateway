package main

import (
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"
)

func putNTP(b []byte, t time.Time) {
	binary.BigEndian.PutUint32(b, uint32(t.Unix()+ntpUnixOffset))
	binary.BigEndian.PutUint32(b[4:], uint32((int64(t.Nanosecond())<<32)/int64(time.Second)))
}

// timeServer answers like the metadata server, with its clock ahead of ours.
func timeServer(t *testing.T, ahead time.Duration, spoil func([]byte)) string {
	t.Helper()
	conn, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	go func() {
		buf := make([]byte, 128)
		for {
			n, from, err := conn.ReadFrom(buf)
			if err != nil {
				return
			}
			answer := make([]byte, 48)
			answer[0], answer[1] = 4<<3|4, 1
			copy(answer[24:32], buf[40:n])
			now := time.Now().Add(ahead)
			putNTP(answer[32:], now)
			putNTP(answer[40:], now)
			if spoil != nil {
				spoil(answer)
			}
			_, _ = conn.WriteTo(answer, from)
		}
	}()
	return conn.LocalAddr().String()
}

func TestQueryClock(t *testing.T) {
	for _, ahead := range []time.Duration{0, 500 * time.Millisecond, -500 * time.Millisecond, 3 * time.Hour} {
		got, err := queryClock(timeServer(t, ahead, nil), time.Second)
		if err != nil || (got-ahead).Abs() > 50*time.Millisecond {
			t.Errorf("ahead %s: got %s, %v", ahead, got, err)
		}
	}
	for name, spoil := range map[string]func([]byte){
		"not synchronised":     func(b []byte) { b[0] |= 3 << 6 },
		"not a server":         func(b []byte) { b[0] = 4<<3 | 3 },
		"refusal":              func(b []byte) { b[1] = 0 },
		"another request":      func(b []byte) { b[24]++ },
		"left before it came":  func(b []byte) { putNTP(b[40:], time.Now().Add(-time.Second)) },
		"held longer than all": func(b []byte) { putNTP(b[40:], time.Now().Add(time.Minute)) },
	} {
		if got, err := queryClock(timeServer(t, 0, spoil), time.Second); err == nil {
			t.Errorf("%s: accepted as %s", name, got)
		}
	}
	silent, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer silent.Close()
	if _, err := queryClock(silent.LocalAddr().String(), 50*time.Millisecond); err == nil {
		t.Error("no answer was accepted")
	}
}

func TestNTPTimeAfter2036(t *testing.T) {
	want := time.Date(2037, 1, 1, 0, 0, 0, 0, time.UTC)
	b := make([]byte, 8)
	putNTP(b, want)
	if got := ntpTime(b); !got.Equal(want) {
		t.Errorf("got %s, want %s", got, want)
	}
}

// fakeClock stands in for the kernel and the metadata server.
type fakeClock struct {
	offset  time.Duration
	err     error
	now     time.Time
	actions []string
	lines   []string
}

func (f *fakeClock) keeper() *clockKeeper {
	return &clockKeeper{
		query: func(timeout time.Duration) (time.Duration, error) {
			if f.err != nil {
				f.now = f.now.Add(timeout)
			}
			return f.offset, f.err
		},
		step:  func(d time.Duration) error { f.actions = append(f.actions, "step "+d.String()); return nil },
		slew:  func(d time.Duration) error { f.actions = append(f.actions, "slew "+d.String()); return nil },
		now:   func() time.Time { return f.now },
		sleep: func(d time.Duration) { f.now = f.now.Add(d) },
		logf:  func(format string, args ...any) { f.lines = append(f.lines, fmt.Sprintf(format, args...)) },
	}
}

func TestClockAtStart(t *testing.T) {
	begin := time.Unix(1_800_000_000, 0)
	for _, tc := range []struct {
		name   string
		offset time.Duration
		err    error
		action string
		line   string
	}{
		{"slow", 496 * time.Millisecond, nil, "step 496ms", "clock set"},
		{"fast", -499 * time.Millisecond, nil, "step -499ms", "clock set"},
		{"far off", 7 * time.Second, nil, "step 7s", "clock ALERT: set"},
		{"no answer", 0, errors.New("no answer"), "", "clock not set"},
		{"absurd", 2 * time.Hour, nil, "", "clock not set"},
	} {
		f := &fakeClock{offset: tc.offset, err: tc.err, now: begin}
		f.keeper().start()
		if got := strings.Join(f.actions, ","); got != tc.action {
			t.Errorf("%s: did %q, want %q", tc.name, got, tc.action)
		}
		if len(f.lines) != 1 || !strings.HasPrefix(f.lines[0], tc.line) {
			t.Errorf("%s: logged %q", tc.name, f.lines)
		}
		if spent := f.now.Sub(begin); spent > clockStart {
			t.Errorf("%s: nexus waited %s", tc.name, spent)
		}
	}
}

// Once nexus runs the clock is never set again, however far off it is.
func TestClockWhileRunning(t *testing.T) {
	f := &fakeClock{err: errors.New("no answer"), now: time.Unix(1_800_000_000, 0)}
	c := f.keeper()
	c.start()
	f.actions, f.lines = nil, nil
	minute := func(n int) {
		for range n {
			f.now = f.now.Add(clockInterval)
			c.update()
		}
	}
	expect := func(when, actions string, lines ...string) {
		t.Helper()
		if got := strings.Join(f.actions, ","); got != actions {
			t.Errorf("%s: did %q, want %q", when, got, actions)
		}
		if len(f.lines) != len(lines) {
			t.Fatalf("%s: logged %q, want %d lines", when, f.lines, len(lines))
		}
		for i, want := range lines {
			if !strings.Contains(f.lines[i], want) {
				t.Errorf("%s: logged %q, want %q", when, f.lines[i], want)
			}
		}
		f.actions, f.lines = nil, nil
	}
	minute(5)
	expect("five minutes without an answer", "")
	minute(20)
	expect("long without an answer", "", "ALERT: no time for")
	f.err, f.offset = nil, 3*time.Second
	minute(2)
	expect("an answer at last, far off", "slew 3s,slew 3s", "ALERT: 3s behind")
	f.offset = 400 * time.Millisecond
	minute(2)
	expect("closer", "slew 400ms,slew 400ms", "fine again")
	f.offset = -2 * time.Hour
	minute(2)
	expect("absurd", "", "ALERT: not corrected")
	f.offset = -time.Millisecond
	minute(1)
	expect("back to normal", "slew -1ms", "fine again")
}
