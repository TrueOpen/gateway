package app

import (
	"context"
	"errors"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	hubv1 "github.com/TrueOpen/nexus/gen/trueopen/hub/v1"
	"github.com/TrueOpen/nexus/internal/chaincli"
)

type statusChain struct {
	waived uint64
	reads  atomic.Int32
}

func (c *statusChain) QueryWaivedBond(context.Context) (uint64, error) { return c.waived, nil }

func (c *statusChain) QueryServiceBond(_ context.Context, operator string) (*hubv1.ServiceBondState, error) {
	c.reads.Add(1)
	switch operator {
	case "active":
		return &hubv1.ServiceBondState{Status: hubv1.ServiceBondStatus_SERVICE_BOND_STATUS_ACTIVE}, nil
	case "registered":
		return &hubv1.ServiceBondState{Status: hubv1.ServiceBondStatus_SERVICE_BOND_STATUS_REGISTERED}, nil
	case "jailed":
		return &hubv1.ServiceBondState{Status: hubv1.ServiceBondStatus_SERVICE_BOND_STATUS_JAILED}, nil
	case "paused":
		return &hubv1.ServiceBondState{Status: hubv1.ServiceBondStatus_SERVICE_BOND_STATUS_ACTIVE, DispatchPaused: true}, nil
	case "left":
		return &hubv1.ServiceBondState{Status: hubv1.ServiceBondStatus_SERVICE_BOND_STATUS_EXITED}, nil
	case "no row":
		return nil, chaincli.ErrNotFound
	}
	return nil, errors.New("down")
}

func TestServiceStatusNamesWhoTheChainRefuses(t *testing.T) {
	operators := []string{"active", "registered", "jailed", "paused", "left", "no row", "unreadable"}
	chain := &statusChain{waived: 1}
	status := &serviceStatus{chain: chain, params: chain, now: time.Now}
	want := map[string]bool{"paused": true, "left": true, "no row": true}
	if got := status.OutOfService(context.Background(), operators); !reflect.DeepEqual(got, want) {
		t.Fatalf("out of service: %v, want %v", got, want)
	}
	bonded := &statusChain{}
	status = &serviceStatus{chain: bonded, params: bonded, now: time.Now}
	if got := status.OutOfService(context.Background(), operators); len(got) != 0 || bonded.reads.Load() != 0 {
		t.Fatalf("a chain that asks every Worker for a bond: %v after %d reads", got, bonded.reads.Load())
	}
}
