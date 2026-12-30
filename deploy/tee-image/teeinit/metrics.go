package main

import (
	"io"
	"net/http"
	"regexp"
	"strings"
	"time"
)

// metricsURL is metrics.listen_addr of every network's nexus.yaml.tmpl. It is loopback: the numbers
// leave the VM only through the serial console.
var metricsURL = "http://127.0.0.1:9464/metrics"

// metricNames maps what nexus serves to the short names on the console. The console is readable by
// the operator, so a name that is not listed here is never printed, whatever nexus serves.
var metricNames = map[string]string{
	"nexus_start_time_seconds": "start_time", "nexus_resident_memory_bytes": "rss_bytes",
	"nexus_go_heap_objects_bytes": "go_heap_bytes", "nexus_go_memory_bytes": "go_memory_bytes",
	"nexus_goroutines": "goroutines", "nexus_open_fds": "fds", "nexus_max_fds": "max_fds",
	"nexus_ingress_connections": "connections", "nexus_dispatch_streams": "streams",
	"nexus_data_disk_bytes": "disk_bytes", "nexus_data_disk_used_bytes": "disk_used_bytes",
	"nexus_block_read_failures_total": "block_read_failures",
	"nexus_block_age_seconds":         "block_age_s", "nexus_event_lag_blocks": "event_lag_blocks",
}

var (
	metricValue     = regexp.MustCompile(`^([a-z_]+)(?:\{quantile="(0\.5|0\.95|0\.99|1)"\})? ([0-9]{1,16}(?:\.[0-9]{1,3})?)[0-9]*$`)
	metricQuantiles = map[string]string{"": "", "0.5": "_p50", "0.95": "_p95", "0.99": "_p99", "1": "_max"}
	metricsClient   = &http.Client{Timeout: 3 * time.Second, Transport: &http.Transport{DisableKeepAlives: true}}
)

// reportMetrics prints one line of numbers about nexus; nothing is printed while nexus does not answer.
func reportMetrics() {
	resp, err := metricsClient.Get(metricsURL)
	if err != nil {
		return
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if err != nil || resp.StatusCode != http.StatusOK {
		return
	}
	if line := metricsLine(string(raw)); line != "" {
		logf("metrics%s", line)
	}
}

// metricsLine returns " name=value" for every known number, in the order served.
func metricsLine(text string) string {
	var b strings.Builder
	seen := map[string]bool{}
	for line := range strings.Lines(text) {
		m := metricValue.FindStringSubmatch(strings.TrimSuffix(line, "\n"))
		if m == nil || metricNames[m[1]] == "" {
			continue
		}
		name := metricNames[m[1]] + metricQuantiles[m[2]]
		if !seen[name] {
			seen[name] = true
			b.WriteString(" " + name + "=" + m[3])
		}
	}
	return b.String()
}
