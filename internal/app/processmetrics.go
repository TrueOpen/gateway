package app

import (
	"log/slog"

	"github.com/TrueOpen/nexus/internal/chaincli"
	"github.com/TrueOpen/nexus/internal/config"
	"github.com/TrueOpen/nexus/internal/dispatchstream"
	"github.com/TrueOpen/nexus/internal/ingress"
	"github.com/TrueOpen/nexus/internal/ops"
	"github.com/TrueOpen/nexus/internal/v1events"
)

// newProcessMetrics builds the loopback metrics endpoint; nil without metrics.listen_addr. events
// is nil while the V1 event bus is off.
func newProcessMetrics(log *slog.Logger, cfg config.MetricsConfig, chain chaincli.Client, events *v1events.Bus,
	ing *ingress.Server, streams *dispatchstream.Hub, dataDisk func() (total, used uint64, err error),
) *ops.ProcessMetrics {
	if cfg.ListenAddr == "" {
		return nil
	}
	c := ops.ProcessMetricsConfig{
		ListenAddr: cfg.ListenAddr, Connections: ing.OpenConnections,
		Streams: func() int { return len(streams.Operators()) }, DataDisk: dataDisk, Log: log,
	}
	if reader, ok := chain.(chaincli.BlockTimeReader); ok {
		c.BlockTime = reader.LatestBlockTime
	}
	if events != nil {
		c.EventLag = events.Lag
	}
	return ops.NewProcessMetrics(c)
}
