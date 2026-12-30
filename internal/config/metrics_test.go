package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestMetricsListenAddrMustBeLoopback(t *testing.T) {
	if cfg := Load(); cfg.Metrics.ListenAddr != "" {
		t.Fatalf("on by default: %q", cfg.Metrics.ListenAddr)
	}
	for addr, ok := range map[string]bool{
		"": true, "127.0.0.1:9464": true, "[::1]:9464": true,
		":9464": false, "0.0.0.0:9464": false, "[::]:9464": false, "10.0.0.1:9464": false,
		"localhost:9464": false, "127.0.0.1": false, "127.0.0.1:0": false,
	} {
		if err := (MetricsConfig{ListenAddr: addr}).Validate(); (err == nil) != ok {
			t.Errorf("%q: %v", addr, err)
		}
	}
	path := filepath.Join(t.TempDir(), "nexus.yaml")
	if err := os.WriteFile(path, []byte("metrics:\n  listen_addr: \"127.0.0.1:9464\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadFile(path)
	if err != nil || cfg.Metrics.ListenAddr != "127.0.0.1:9464" {
		t.Fatalf("%q, %v", cfg.Metrics.ListenAddr, err)
	}
}
