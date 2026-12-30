package ops

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"
)

// Everything the endpoint may say. A new metric must be added here on purpose: the numbers leave
// the machine, so nothing that identifies an order, a user or a node may be among them.
var allowedMetrics = []string{
	"nexus_block_age_seconds", "nexus_block_read_failures_total", "nexus_data_disk_bytes", "nexus_data_disk_used_bytes", "nexus_dispatch_streams", "nexus_event_lag_blocks",
	"nexus_go_heap_objects_bytes", "nexus_go_memory_bytes", "nexus_goroutines", "nexus_ingress_connections",
	"nexus_max_fds", "nexus_open_fds", "nexus_resident_memory_bytes", "nexus_start_time_seconds",
}

var metricLine = regexp.MustCompile(`^([a-z_]+)(\{quantile="(0\.5|0\.95|0\.99|1)"\})? [0-9]+(\.[0-9]+)?$`)

func fullProcessMetrics(now func() time.Time) *ProcessMetrics {
	return NewProcessMetrics(ProcessMetricsConfig{
		ListenAddr: "127.0.0.1:0", Now: now,
		BlockTime:   func(context.Context) (time.Time, error) { return now().Add(-time.Second), nil },
		EventLag:    func() (uint64, bool) { return 1, true },
		Connections: func() int64 { return 7 },
		Streams:     func() int { return 3 },
		DataDisk:    func() (uint64, uint64, error) { return 100, 42, nil },
	})
}

func TestProcessMetricsServesOnlyTheAllowedNumbers(t *testing.T) {
	p := fullProcessMetrics(time.Now)
	p.sample(context.Background())
	var names []string
	for line := range strings.Lines(string(p.render())) {
		line = strings.TrimSuffix(line, "\n")
		if strings.HasPrefix(line, "# TYPE ") {
			continue
		}
		m := metricLine.FindStringSubmatch(line)
		if m == nil {
			t.Fatalf("not a plain number: %q", line)
		}
		names = append(names, m[1])
	}
	slices.Sort(names)
	names = slices.Compact(names)
	want := allowedMetrics
	if runtime.GOOS != "linux" { // no /proc
		want = slices.DeleteFunc(slices.Clone(want), func(n string) bool {
			return n == "nexus_max_fds" || n == "nexus_open_fds" || n == "nexus_resident_memory_bytes"
		})
	}
	if !slices.Equal(names, want) {
		t.Fatalf("got  %v\nwant %v", names, want)
	}
	for _, line := range []string{"nexus_ingress_connections 7\n", "nexus_dispatch_streams 3\n", "nexus_data_disk_bytes 100\n", "nexus_data_disk_used_bytes 42\n"} {
		if !strings.Contains(string(p.render()), line) {
			t.Errorf("missing %q", line)
		}
	}
}

// While the chain node is away the age keeps growing and the error text stays inside.
func TestProcessMetricsBlockAgeGrowsWhileTheChainIsAway(t *testing.T) {
	now := time.Unix(1000, 0)
	var fail error
	p := NewProcessMetrics(ProcessMetricsConfig{Now: func() time.Time { return now }, BlockTime: func(context.Context) (time.Time, error) {
		if fail != nil {
			return time.Time{}, fail
		}
		return time.Unix(1001, 0), nil // ahead of this clock
	}})
	p.sample(context.Background())
	if got := p.blockAge.sorted(); !slices.Equal(got, []float64{0}) {
		t.Fatalf("a block from the future: %v", got)
	}
	fail = errors.New("dial node.example: refused")
	now = time.Unix(1011, 0)
	p.sample(context.Background())
	out := string(p.render())
	for _, want := range []string{"nexus_block_age_seconds{quantile=\"1\"} 10\n", "nexus_block_read_failures_total 1\n"} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q in\n%s", want, out)
		}
	}
	if strings.Contains(out, "node.example") {
		t.Fatalf("error text served:\n%s", out)
	}
}

func TestProcessMetricsLeavesOutWhatItDoesNotKnow(t *testing.T) {
	p := NewProcessMetrics(ProcessMetricsConfig{
		BlockTime: func(context.Context) (time.Time, error) { return time.Time{}, errors.New("not yet") },
		EventLag:  func() (uint64, bool) { return 0, false },
		DataDisk:  func() (uint64, uint64, error) { return 0, 0, errors.New("no file system") },
	})
	p.sample(context.Background())
	out := string(p.render())
	for _, name := range []string{"nexus_block_age_seconds", "nexus_event_lag_blocks", "nexus_ingress_connections", "nexus_dispatch_streams", "nexus_data_disk"} {
		if strings.Contains(out, name) {
			t.Errorf("%s is served without a value:\n%s", name, out)
		}
	}
}

func TestQuantilesCoverTheLastWindow(t *testing.T) {
	var w window
	for range sampleWindow {
		w.add(1e6) // pushed out below
	}
	for i := range sampleWindow {
		w.add(float64(i + 1))
	}
	s := w.sorted()
	for q, want := range map[float64]float64{0.5: 150, 0.95: 285, 0.99: 297, 1: 300} {
		if got := quantile(s, q); got != want {
			t.Errorf("quantile %v = %v, want %v", q, got, want)
		}
	}
	if got := quantile([]float64{4}, 0.5); got != 4 {
		t.Errorf("one sample: %v", got)
	}
}

func TestProcessMetricsEndpoint(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()

	// A taken port costs the metrics, not the process.
	p := fullProcessMetrics(time.Now)
	p.cfg.ListenAddr = addr
	if err := p.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := p.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	_ = ln.Close()

	if err := p.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		method, path string
		status       int
	}{{"GET", "/metrics", 200}, {"POST", "/metrics", 405}, {"GET", "/", 404}, {"GET", "/debug/pprof/", 404}} {
		req, _ := http.NewRequest(tc.method, "http://"+addr+tc.path, nil)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != tc.status || tc.status == 200 && !strings.Contains(string(body), "nexus_goroutines ") {
			t.Errorf("%s %s: %d %s", tc.method, tc.path, resp.StatusCode, body)
		}
	}
	if err := p.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	if c, err := net.Dial("tcp", addr); err == nil {
		_ = c.Close()
		t.Fatal("still listening after Stop")
	}
}

// A panicking source costs its reading, not the process, and leaves nothing locked behind.
func TestProcessMetricsSamplingSurvivesAPanic(t *testing.T) {
	var logged bytes.Buffer
	p := NewProcessMetrics(ProcessMetricsConfig{
		Log:       slog.New(slog.NewTextHandler(&logged, nil)),
		BlockTime: func(context.Context) (time.Time, error) { return time.Now(), nil },
		EventLag:  func() (uint64, bool) { panic("broken source") },
	})
	p.sampleGuarded(context.Background())
	p.sampleGuarded(context.Background())
	if got := len(p.blockAge.sorted()); got != 2 {
		t.Fatalf("%d block readings, want 2", got)
	}
	if !strings.Contains(string(p.render()), "nexus_block_age_seconds") {
		t.Fatal("no numbers after a panic")
	}
	if n := strings.Count(logged.String(), "sample panicked"); n != 1 {
		t.Fatalf("logged %d times, want once:\n%s", n, logged.String())
	}
}
