package config

import (
	"fmt"
	"net/netip"
)

// MetricsConfig serves the health of the process (memory, goroutines, file descriptors, connection
// counts, data disk, distance to the chain tip) at GET /metrics on a listener of its own.
type MetricsConfig struct {
	// ListenAddr is a loopback IP address and port; empty serves nothing.
	ListenAddr string `yaml:"listen_addr"`
}

// Validate refuses every address that is not loopback: the endpoint has no authentication.
func (c MetricsConfig) Validate() error {
	if c.ListenAddr == "" {
		return nil
	}
	addr, err := netip.ParseAddrPort(c.ListenAddr)
	if err != nil || !addr.Addr().IsLoopback() || addr.Port() == 0 {
		return fmt.Errorf("metrics.listen_addr %q must be a loopback IP address and a port", c.ListenAddr)
	}
	return nil
}
