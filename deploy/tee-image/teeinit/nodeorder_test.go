package main

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"testing"
)

func TestNodeOrderAttribute(t *testing.T) {
	raw, err := os.ReadFile("../networks/testnet/network.json")
	if err != nil {
		t.Fatal(err)
	}
	const (
		refused = "attribute trueopen-chain-nodes refused, the chain nodes keep the order of the image: it must name each of the 4 nodes of the image once"
		unread  = "attribute trueopen-chain-nodes not read, the chain nodes keep the order of the image: instance attribute trueopen-chain-nodes"
	)
	asBuilt := []string{"primary", "backup-1", "backup-2", "backup-3"}
	for name, tc := range map[string]struct {
		status int
		value  string
		want   []string
		logged string
	}{
		"missing":      {http.StatusNotFound, "", asBuilt, ""},
		"other order":  {http.StatusOK, "backup-2, backup-1,primary,backup-3\n", []string{"backup-2", "backup-1", "primary", "backup-3"}, ""},
		"as built":     {http.StatusOK, "primary,backup-1,backup-2,backup-3", asBuilt, ""},
		"empty":        {http.StatusOK, "", asBuilt, refused},
		"one left out": {http.StatusOK, "backup-2,backup-1,primary", asBuilt, refused},
		"one twice":    {http.StatusOK, "backup-2,backup-2,primary,backup-3", asBuilt, refused},
		"one too many": {http.StatusOK, "backup-2,backup-1,primary,backup-3,primary", asBuilt, refused},
		"own node":     {http.StatusOK, "hunter2,backup-1,backup-2,backup-3", asBuilt, refused},
		"address":      {http.StatusOK, "hunter2:9443,primary,backup-1,backup-2,backup-3", asBuilt, refused},
		"too long":     {http.StatusOK, strings.Repeat("hunter2,", 200), asBuilt, unread + " is longer than 1024 bytes"},
		"no access":    {http.StatusForbidden, "hunter2", asBuilt, unread + ": HTTP 403"},
	} {
		t.Run(name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.value))
			}))
			defer srv.Close()
			old := metadataBase
			metadataBase = srv.URL + "/"
			defer func() { metadataBase = old }()

			cfg, err := loadNetwork(raw)
			if err != nil {
				t.Fatal(err)
			}
			var logged []string
			readNodeOrder(cfg, func(format string, args ...any) { logged = append(logged, fmt.Sprintf(format, args...)) })
			want := []string{"chain nodes, first choice first: " + strings.Join(tc.want, ", ")}
			if tc.logged != "" {
				want = append([]string{tc.logged}, want...)
			}
			if !slices.Equal(logged, want) {
				t.Errorf("logged %q", logged)
			}
			// Each node has a gRPC and an RPC tunnel; both must lead to it, with its own key.
			for i := range cfg.Tunnels {
				tun, node := &cfg.Tunnels[i], cfg.Nodes[tc.want[i/2]]
				listen, port := fmt.Sprintf("127.0.0.1:%d", 9090+i/2), 9443
				if i%2 == 1 {
					listen, port = fmt.Sprintf("127.0.0.1:%d", 26657+i/2), 26667
				}
				if tun.Listen != listen || tun.remote != (remote{Addr: fmt.Sprintf("%s:%d", node.Host, port), SPKISHA256: node.SPKISHA256}) {
					t.Errorf("tunnel %d: %s leads to %+v", i, tun.Listen, tun.remote)
				}
			}
		})
	}
}

func TestNodeOrderNeedsTheSamePorts(t *testing.T) {
	pin := strings.Repeat("ab", 32)
	cfg, err := loadNetwork([]byte(`{"nodes":{"a":{"host":"a","spki_sha256":"` + pin + `"},"b":{"host":"b","spki_sha256":"` + pin + `"}},"tunnels":[
		{"listen":"127.0.0.1:9090","alpn":["h2"],"node":"a","port":9443},{"listen":"127.0.0.1:9091","alpn":["h2"],"node":"b","port":9444}]}`))
	if err != nil {
		t.Fatal(err)
	}
	if err := cfg.reorder([]string{"b", "a"}); err == nil || cfg.Tunnels[0].remote.Addr != "a:9443" || cfg.Tunnels[1].remote.Addr != "b:9444" {
		t.Fatalf("%v, %+v, %+v", err, cfg.Tunnels[0].remote, cfg.Tunnels[1].remote)
	}
}
