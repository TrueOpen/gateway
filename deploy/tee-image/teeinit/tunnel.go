package main

import (
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// A Builder believes its chain node: whoever chooses the node can show it a chain with invented
// Workers and have user prompts sent to them. The chain nodes are therefore part of the measured
// image, by address and TLS key. nexus talks to a loopback port, and teeinit carries the bytes over
// TLS to a node whose key matches.
type networkConfig struct {
	// Nodes names each chain node once, so that replacing one is a change in one place.
	Nodes   map[string]chainNode `json:"nodes"`
	Tunnels []tunnel             `json:"tunnels"`
}

type chainNode struct {
	Host       string `json:"host"`
	SPKISHA256 string `json:"spki_sha256"`
}

type tunnel struct {
	Listen string   `json:"listen"`
	ALPN   []string `json:"alpn"`
	// Node and Port are where the tunnel leads. Several nodes are several tunnels, listed in the
	// nexus configuration as chain.backups: nexus compares block heights before it switches, a
	// tunnel cannot.
	Node string `json:"node"`
	Port uint16 `json:"port"`

	remote remote // Node and Port resolved by loadNetwork

	failures atomic.Uint64
	reported atomic.Int64 // when a failure was last logged, in Unix seconds
}

type remote struct {
	Addr       string
	SPKISHA256 string
}

func loadNetwork(raw []byte) (*networkConfig, error) {
	var cfg networkConfig
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&cfg); err != nil {
		return nil, fmt.Errorf("network.json: %w", err)
	}
	if len(cfg.Tunnels) == 0 {
		return nil, fmt.Errorf("network.json: no tunnels")
	}
	used := map[string]bool{}
	for i := range cfg.Tunnels {
		t := &cfg.Tunnels[i]
		host, _, err := net.SplitHostPort(t.Listen)
		if err != nil || host != "127.0.0.1" {
			return nil, fmt.Errorf("network.json: listen %q must be on 127.0.0.1", t.Listen)
		}
		if _, ok := cfg.Nodes[t.Node]; !ok || t.Port == 0 {
			return nil, fmt.Errorf("network.json: tunnel %s needs a port and one of the nodes, got node %q port %d", t.Listen, t.Node, t.Port)
		}
		used[t.Node] = true
		t.remote = cfg.remote(t)
	}
	for name, node := range cfg.Nodes {
		if node.Host == "" || strings.ContainsAny(node.Host, ":/ ") {
			return nil, fmt.Errorf("network.json: node %q: host %q must be a name or an IPv4 address without a port", name, node.Host)
		}
		if pin, err := hex.DecodeString(node.SPKISHA256); err != nil || len(pin) != sha256.Size {
			return nil, fmt.Errorf("network.json: node %q needs a 32-byte hex spki_sha256", name)
		}
		if !used[name] {
			return nil, fmt.Errorf("network.json: no tunnel leads to node %q", name)
		}
	}
	return &cfg, nil
}

func (cfg *networkConfig) remote(t *tunnel) remote {
	node := cfg.Nodes[t.Node]
	return remote{Addr: net.JoinHostPort(node.Host, strconv.Itoa(int(t.Port))), SPKISHA256: node.SPKISHA256}
}

func startTunnels(path string) error {
	raw, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	cfg, err := loadNetwork(raw)
	if err != nil {
		return err
	}
	readNodeOrder(cfg, logf)
	for i := range cfg.Tunnels {
		t := &cfg.Tunnels[i]
		l, err := net.Listen("tcp", t.Listen)
		if err != nil {
			return err
		}
		go t.serve(l)
	}
	return nil
}

func (t *tunnel) serve(l net.Listener) {
	for {
		c, err := l.Accept()
		if err != nil {
			time.Sleep(100 * time.Millisecond)
			continue
		}
		go t.handle(c)
	}
}

func (t *tunnel) handle(local net.Conn) {
	defer local.Close()
	up, err := dialPinned(t.remote, t.ALPN)
	if err != nil {
		// nexus retries at once and forever; say it once a minute.
		n, now, last := t.failures.Add(1), time.Now().Unix(), t.reported.Load()
		if now-last >= 60 && t.reported.CompareAndSwap(last, now) {
			logf("chain connection %s to %s: %v (failures so far: %d)", t.Listen, t.remote.Addr, err, n)
		}
		return
	}
	defer up.Close()
	down := make(chan struct{})
	go func() { _, _ = io.Copy(local, up); close(down) }()
	sent := make(chan struct{})
	go func() { _, _ = io.Copy(up, local); _ = up.CloseWrite(); close(sent) }()
	// When the node is done, nothing more can come: close towards nexus at once. Left open, the
	// connection stays in nexus's pool and swallows the next request sent on it.
	select {
	case <-down:
	case <-sent:
		// nexus is done sending; an answer may still be on its way.
		select {
		case <-down:
		case <-time.After(5 * time.Second):
		}
	}
}

// dialPinned accepts exactly the pinned key, whatever certificate carries it.
func dialPinned(r remote, alpn []string) (*tls.Conn, error) {
	host, _, _ := net.SplitHostPort(r.Addr)
	d := tls.Dialer{
		NetDialer: &net.Dialer{Timeout: 5 * time.Second, KeepAlive: 15 * time.Second},
		Config: &tls.Config{
			MinVersion:         tls.VersionTLS13,
			ServerName:         host,
			NextProtos:         slices.Clone(alpn),
			InsecureSkipVerify: true, // replaced by the key comparison below
			VerifyConnection: func(cs tls.ConnectionState) error {
				return checkPin(cs.PeerCertificates, r.SPKISHA256)
			},
		},
	}
	c, err := d.Dial("tcp", r.Addr)
	if err != nil {
		return nil, err
	}
	return c.(*tls.Conn), nil
}

func checkPin(certs []*x509.Certificate, want string) error {
	if len(certs) == 0 {
		return fmt.Errorf("no certificate")
	}
	got := sha256.Sum256(certs[0].RawSubjectPublicKeyInfo)
	if !strings.EqualFold(hex.EncodeToString(got[:]), want) {
		return fmt.Errorf("TLS key is not the one in the image")
	}
	return nil
}
