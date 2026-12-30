package main

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// Whatever is served, only known names with a number reach the console.
func TestMetricsLinePrintsOnlyKnownNumbers(t *testing.T) {
	served := strings.Join([]string{
		"# TYPE nexus_goroutines gauge", "nexus_goroutines 812", "nexus_goroutines 999",
		"nexus_open_fds 143", "nexus_data_disk_bytes 7516192768", "nexus_data_disk_used_bytes 4096", "nexus_block_age_seconds{quantile=\"0.95\"} 0.8123456", "nexus_block_age_seconds{quantile=\"1\"} 5.2",
		"nexus_event_lag_blocks{quantile=\"0.5\"} 1",
		"nexus_orders{task=\"0xabc\"} 1", "nexus_open_fds{task=\"0xabc\"} 1", "nexus_max_fds secret", "nexus_max_fds 1 secret",
		"nexus_resident_memory_bytes -1", "task_0xabc 1", "",
	}, "\n")
	const want = " goroutines=812 fds=143 disk_bytes=7516192768 disk_used_bytes=4096 block_age_s_p95=0.812 block_age_s_max=5.2 event_lag_blocks_p50=1"
	if got := metricsLine(served); got != want {
		t.Fatalf("got  %q\nwant %q", got, want)
	}
	if got := metricsLine("<html>not found</html>"); got != "" {
		t.Fatalf("%q", got)
	}
}

// A slow, failing or absent nexus only costs the line.
func TestReportMetricsSurvivesAnAbsentNexus(t *testing.T) {
	old := metricsURL
	defer func() { metricsURL = old }()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(500) }))
	metricsURL = srv.URL
	reportMetrics()
	srv.Close()
	reportMetrics()
}

func TestNetworksServeMetricsWhereTeeinitReadsThem(t *testing.T) {
	files, err := filepath.Glob("../networks/*/nexus.yaml.tmpl")
	if err != nil || len(files) == 0 {
		t.Fatalf("%v, %v", files, err)
	}
	addr := strings.TrimSuffix(strings.TrimPrefix(metricsURL, "http://"), "/metrics")
	for _, f := range files {
		raw, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(raw), "\nmetrics:\n  listen_addr: \""+addr+"\"\n") {
			t.Errorf("%s does not serve metrics on %s", f, addr)
		}
	}
}

// teeinit is process 1: a panic in a report must not leave it.
func TestGuardedKeepsAPanicInside(t *testing.T) {
	ran := false
	guarded("test", func() { panic("secret") })
	guarded("test", func() { ran = true })
	if !ran {
		t.Fatal("the next report did not run")
	}
}

func TestHeartbeatShowsMemoryFileSystemsApart(t *testing.T) {
	line := heartbeatLine()
	for _, name := range []string{"mem_available_kb", "mem_cached_kb", "mem_shmem_kb", "mem_anon_kb"} {
		if !regexp.MustCompile(` ` + name + `=[0-9]+ `).MatchString(line) {
			t.Errorf("no %s in %q", name, line)
		}
	}
}
