package main

import (
	"fmt"
	"slices"
	"strings"
)

// The optional attribute trueopen-chain-nodes says which of the measured chain nodes nexus uses
// first: all their names from network.json, separated by commas. It can only change the order. An
// address or a key never comes from it, so gateways with one image can prefer different nodes. It is
// read once, when the machine starts. Without the attribute, or with any other value, the order of
// the image stays: a wrong value never stops the start.
const nodeOrderAttribute = "trueopen-chain-nodes"

// readNodeOrder does not log a refused value, only that there is one.
func readNodeOrder(cfg *networkConfig, logf func(format string, args ...any)) {
	value, found, err := metadataValue(nodeOrderAttribute, 1024)
	switch {
	case err != nil:
		logf("attribute %s not read, the chain nodes keep the order of the image: %v", nodeOrderAttribute, err)
	case found:
		names := strings.Split(value, ",")
		for i := range names {
			names[i] = strings.TrimSpace(names[i])
		}
		if err := cfg.reorder(names); err != nil {
			logf("attribute %s refused, the chain nodes keep the order of the image: %v", nodeOrderAttribute, err)
		}
	}
	logf("chain nodes, first choice first: %s", strings.Join(cfg.order(), ", "))
}

// order lists the nodes as nexus tries them: network.json lists the tunnels of its first node first.
func (cfg *networkConfig) order() []string {
	var names []string
	for i := range cfg.Tunnels {
		if n := cfg.Tunnels[i].Node; !slices.Contains(names, n) {
			names = append(names, n)
		}
	}
	return names
}

// reorder leads the tunnels of the first node to names[0] and so on. The loopback ports, and with
// them the nexus configuration, stay as they are. On an error nothing has changed.
func (cfg *networkConfig) reorder(names []string) error {
	old := cfg.order()
	sorted, want := slices.Sorted(slices.Values(names)), slices.Sorted(slices.Values(old))
	if !slices.Equal(sorted, want) {
		return fmt.Errorf("it must name each of the %d nodes of the image once", len(old))
	}
	// A node may take the place of another one only if it serves the same ports.
	services := map[string]string{}
	for i := range cfg.Tunnels {
		t := &cfg.Tunnels[i]
		services[t.Node] += fmt.Sprintf("%d %q\n", t.Port, t.ALPN)
	}
	for _, n := range old {
		if services[n] != services[old[0]] {
			return fmt.Errorf("the nodes of the image do not all serve the same ports")
		}
	}
	for i := range cfg.Tunnels {
		t := &cfg.Tunnels[i]
		t.Node = names[slices.Index(old, t.Node)]
		t.remote = cfg.remote(t)
	}
	return nil
}
