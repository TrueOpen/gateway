package ops

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net"
	"net/http"
	"os"
	"runtime"
	runtimemetrics "runtime/metrics"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// ProcessMetricsPath is where ProcessMetrics is served, on its own loopback listener.
const ProcessMetricsPath = "/metrics"

const (
	sampleInterval = 2 * time.Second
	// sampleWindow is how many samples the quantiles cover: ten minutes.
	sampleWindow = 300
)

// ProcessMetricsConfig wires ProcessMetrics. A nil source leaves its metrics out.
type ProcessMetricsConfig struct {
	// ListenAddr is a loopback address (config.MetricsConfig.Validate enforces it).
	ListenAddr string
	// BlockTime reads the time of the newest block the chain node has.
	BlockTime func(ctx context.Context) (time.Time, error)
	// EventLag returns the blocks between the chain tip and the last handled one, and whether it is known.
	EventLag func() (uint64, bool)
	// Connections counts the open connections of the ingress port.
	Connections func() int64
	// Streams counts the bound dispatch streams.
	Streams func() int
	// DataDisk returns the size and the used bytes of the file system of the data directory.
	DataDisk func() (total, used uint64, err error)
	Now      func() time.Time
	Log      *slog.Logger
}

// ProcessMetrics serves the health of this process as numbers in the Prometheus text format: memory,
// goroutines, file descriptors, connection counts, the data disk and how far it is behind the chain. It carries no
// labels other than the quantile and no identifiers, addresses, configuration or error texts.
//
// It samples on its own goroutine and is never in the way of an order: a source that fails leaves
// its number out, and a port that cannot be opened is logged and leaves the process without metrics.
type ProcessMetrics struct {
	cfg     ProcessMetricsConfig
	log     *slog.Logger
	started time.Time

	mu            sync.Mutex
	lastBlock     time.Time
	blockFailures uint64
	blockAge      window
	eventLag      window

	panicLog sync.Once

	srv    *http.Server
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// NewProcessMetrics builds ProcessMetrics; nothing is read or served before Start.
func NewProcessMetrics(cfg ProcessMetricsConfig) *ProcessMetrics {
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Log == nil {
		cfg.Log = slog.New(slog.DiscardHandler)
	}
	return &ProcessMetrics{cfg: cfg, log: cfg.Log, started: cfg.Now()}
}

// Start opens the listener and samples in the background until Stop. It never fails.
func (p *ProcessMetrics) Start(context.Context) error {
	ln, err := net.Listen("tcp", p.cfg.ListenAddr)
	if err != nil {
		p.log.Error("process metrics not served", "listen", p.cfg.ListenAddr, "err", err)
		return nil
	}
	mux := http.NewServeMux()
	mux.Handle("GET "+ProcessMetricsPath, p.Handler())
	p.srv = &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second, WriteTimeout: 10 * time.Second, IdleTimeout: 2 * time.Minute}
	ctx, cancel := context.WithCancel(context.Background())
	p.cancel = cancel
	p.wg.Add(2)
	go func() {
		defer p.wg.Done()
		if err := p.srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			p.log.Error("process metrics server stopped", "err", err)
		}
	}()
	go func() {
		defer p.wg.Done()
		ticker := time.NewTicker(sampleInterval)
		defer ticker.Stop()
		for {
			p.sampleGuarded(ctx)
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
	p.log.Info("process metrics served", "listen", ln.Addr().String())
	return nil
}

// Stop closes the listener and ends the sampling.
func (p *ProcessMetrics) Stop(context.Context) error {
	if p.cancel == nil {
		return nil
	}
	p.cancel()
	err := p.srv.Close()
	p.wg.Wait()
	return err
}

// sampleGuarded keeps a panic in a source from ending the process: it costs that reading only. The
// first one is logged.
func (p *ProcessMetrics) sampleGuarded(ctx context.Context) {
	defer func() {
		if r := recover(); r != nil {
			p.panicLog.Do(func() { p.log.Error("process metrics sample panicked", "err", fmt.Sprint(r)) })
		}
	}()
	p.sample(ctx)
}

// sample takes one reading of the chain. While the chain node does not answer, the age keeps growing
// from the last block seen, so an outage shows in the quantiles instead of leaving a gap.
func (p *ProcessMetrics) sample(ctx context.Context) {
	if p.cfg.BlockTime != nil {
		readCtx, cancel := context.WithTimeout(ctx, sampleInterval)
		at, err := p.cfg.BlockTime(readCtx)
		cancel()
		if ctx.Err() != nil {
			return
		}
		p.addBlock(at, err, p.cfg.Now())
	}
	if p.cfg.EventLag != nil {
		if lag, known := p.cfg.EventLag(); known {
			p.mu.Lock()
			p.eventLag.add(float64(lag))
			p.mu.Unlock()
		}
	}
}

func (p *ProcessMetrics) addBlock(at time.Time, err error, now time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err != nil {
		p.blockFailures++
	} else if at.After(p.lastBlock) {
		p.lastBlock = at
	}
	if !p.lastBlock.IsZero() {
		// The block time may be slightly ahead of this machine's clock.
		p.blockAge.add(max(0, now.Sub(p.lastBlock).Seconds()))
	}
}

// Handler serves the current numbers.
func (p *ProcessMetrics) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		_, _ = w.Write(p.render())
	})
}

func (p *ProcessMetrics) render() []byte {
	var b bytes.Buffer
	put := func(name, kind string, value float64) {
		fmt.Fprintf(&b, "# TYPE %s %s\n%s %s\n", name, kind, name, number(value))
	}
	put("nexus_start_time_seconds", "gauge", float64(p.started.Unix()))
	put("nexus_goroutines", "gauge", float64(runtime.NumGoroutine()))
	heap := []runtimemetrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}, {Name: "/memory/classes/total:bytes"}}
	runtimemetrics.Read(heap)
	for i, name := range []string{"nexus_go_heap_objects_bytes", "nexus_go_memory_bytes"} {
		if heap[i].Value.Kind() == runtimemetrics.KindUint64 {
			put(name, "gauge", float64(heap[i].Value.Uint64()))
		}
	}
	if kb, ok := procNumber("/proc/self/status", "VmRSS:"); ok {
		put("nexus_resident_memory_bytes", "gauge", kb*1024)
	}
	if fds, err := os.ReadDir("/proc/self/fd"); err == nil {
		put("nexus_open_fds", "gauge", float64(len(fds)))
	}
	if limit, ok := procNumber("/proc/self/limits", "Max open files"); ok {
		put("nexus_max_fds", "gauge", limit)
	}
	if p.cfg.Connections != nil {
		put("nexus_ingress_connections", "gauge", float64(p.cfg.Connections()))
	}
	if p.cfg.Streams != nil {
		put("nexus_dispatch_streams", "gauge", float64(p.cfg.Streams()))
	}
	if p.cfg.DataDisk != nil {
		if total, used, err := p.cfg.DataDisk(); err == nil {
			put("nexus_data_disk_bytes", "gauge", float64(total))
			put("nexus_data_disk_used_bytes", "gauge", float64(used))
		}
	}

	p.mu.Lock()
	blockAge, eventLag, failures := p.blockAge.sorted(), p.eventLag.sorted(), p.blockFailures
	p.mu.Unlock()
	if p.cfg.BlockTime != nil {
		put("nexus_block_read_failures_total", "counter", float64(failures))
	}
	quantiles := func(name string, sorted []float64) {
		if len(sorted) == 0 {
			return
		}
		fmt.Fprintf(&b, "# TYPE %s gauge\n", name)
		for _, q := range []string{"0.5", "0.95", "0.99", "1"} {
			f, _ := strconv.ParseFloat(q, 64)
			fmt.Fprintf(&b, "%s{quantile=%q} %s\n", name, q, number(quantile(sorted, f)))
		}
	}
	quantiles("nexus_block_age_seconds", blockAge)
	quantiles("nexus_event_lag_blocks", eventLag)
	return b.Bytes()
}

func number(v float64) string { return strconv.FormatFloat(v, 'f', -1, 64) }

// procNumber returns the first number after prefix in a /proc file of "name value" lines.
func procNumber(path, prefix string) (float64, bool) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return 0, false
	}
	for line := range strings.Lines(string(raw)) {
		rest, ok := strings.CutPrefix(line, prefix)
		if !ok {
			continue
		}
		fields := strings.Fields(rest)
		if len(fields) == 0 {
			return 0, false
		}
		n, err := strconv.ParseUint(fields[0], 10, 64)
		return float64(n), err == nil
	}
	return 0, false
}

// window keeps the last sampleWindow values.
type window struct {
	values []float64
	next   int
}

func (w *window) add(v float64) {
	if len(w.values) < sampleWindow {
		w.values = append(w.values, v)
		return
	}
	w.values[w.next] = v
	w.next = (w.next + 1) % sampleWindow
}

func (w *window) sorted() []float64 {
	s := slices.Clone(w.values)
	slices.Sort(s)
	return s
}

// quantile is the smallest value that at least a share q of the sorted values does not exceed.
func quantile(sorted []float64, q float64) float64 {
	return sorted[max(0, int(math.Ceil(q*float64(len(sorted))))-1)]
}
