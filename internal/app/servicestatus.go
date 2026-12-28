package app

import (
	"context"
	"errors"
	"sync"
	"time"

	hubv1 "github.com/TrueOpen/nexus/gen/trueopen/hub/v1"
	"github.com/TrueOpen/nexus/internal/chaincli"
)

const (
	serviceStatusTimeout  = 2 * time.Second
	serviceStatusParallel = 8
)

// serviceStatus implements handraise.ServiceStatus from the Workers' bond rows. It is asked only on
// a chain that credits every Worker with a bond (no_bond.waived_bond): there a Worker leaves without
// an unbonding time, while the candidate pool lists it to the end of the epoch.
type serviceStatus struct {
	chain interface {
		QueryServiceBond(ctx context.Context, operator string) (*hubv1.ServiceBondState, error)
	}
	params chaincli.WaivedBondReader
	now    func() time.Time

	mu       sync.Mutex
	waived   bool
	waivedAt time.Time
}

// OutOfService returns the operators whose bond row says that the chain refuses them as winners. An
// operator whose row cannot be read in time is not among them.
func (s *serviceStatus) OutOfService(ctx context.Context, operators []string) map[string]bool {
	ctx, cancel := context.WithTimeout(ctx, serviceStatusTimeout)
	defer cancel()
	if len(operators) == 0 || !s.bondWaived(ctx) {
		return nil
	}
	var (
		wg    sync.WaitGroup
		mu    sync.Mutex
		out   = map[string]bool{}
		slots = make(chan struct{}, serviceStatusParallel)
	)
	for _, operator := range operators {
		slots <- struct{}{}
		wg.Add(1)
		go func() {
			defer func() { <-slots; wg.Done() }()
			bond, err := s.chain.QueryServiceBond(ctx, operator)
			if err != nil && !errors.Is(err, chaincli.ErrNotFound) || err == nil && inService(bond) {
				return
			}
			mu.Lock()
			out[operator] = true
			mu.Unlock()
		}()
	}
	wg.Wait()
	return out
}

// inService is the chain's rule for a winner: a live or jailed bond row that is not paused.
func inService(bond *hubv1.ServiceBondState) bool {
	switch bond.GetStatus() {
	case hubv1.ServiceBondStatus_SERVICE_BOND_STATUS_REGISTERED, hubv1.ServiceBondStatus_SERVICE_BOND_STATUS_ACTIVE,
		hubv1.ServiceBondStatus_SERVICE_BOND_STATUS_JAILED:
		return !bond.GetDispatchPaused()
	}
	return false
}

func (s *serviceStatus) bondWaived(ctx context.Context) bool {
	now := s.now()
	s.mu.Lock()
	waived, at := s.waived, s.waivedAt
	s.mu.Unlock()
	if !at.IsZero() && now.Sub(at) < liabilityParamsRefresh {
		return waived
	}
	amount, err := s.params.QueryWaivedBond(ctx)
	if err != nil {
		return waived
	}
	s.mu.Lock()
	s.waived, s.waivedAt = amount > 0, now
	s.mu.Unlock()
	return amount > 0
}
