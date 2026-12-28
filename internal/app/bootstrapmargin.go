package app

import (
	"context"
	"math"
	"sync"
	"time"

	taskv1 "github.com/TrueOpen/nexus/gen/trueopen/task/v1"
	"github.com/TrueOpen/nexus/internal/chaincli"
	"github.com/TrueOpen/nexus/internal/config"
)

// The record of an order is admitted on the bond that counts at the block that carries it, up to
// record_deadline_blocks after the offer. Bootstrap funds stop counting at a time known in advance
// (hub ServiceBondAdmissionV1.bootstrap_expiry_time), so an order offered shortly before it must be
// covered without them.
const (
	// slowBlockInterval is the least block time the record window is converted with: blocks can
	// come slower than configured.
	slowBlockInterval = 3 * time.Second
	// recordWindowRefresh is how long record_deadline_blocks is used before it is read again.
	recordWindowRefresh = 30 * time.Second
)

// recordWindowReader reads record_deadline_blocks.
type recordWindowReader interface {
	QueryDispatchParams(ctx context.Context) (*taskv1.DispatchParamsV1, error)
}

// bootstrapMargin decides until when the bootstrap funds behind a Worker are counted for an offer.
// A nil *bootstrapMargin counts them never.
type bootstrapMargin struct {
	chain    recordWindowReader
	fixed    time.Duration // dispatch.bootstrap_expiry_margin_ms; 0 works it out
	interval time.Duration
	now      func() time.Time

	mu     sync.Mutex
	blocks uint64
	readAt time.Time
}

func newBootstrapMargin(chain recordWindowReader, fixed, interval time.Duration, now func() time.Time) *bootstrapMargin {
	return &bootstrapMargin{chain: chain, fixed: fixed, interval: max(interval, slowBlockInterval), now: now}
}

// margin is how long before their end the funds stop counting: the configured time, or twice the
// longest time from an offer to its record, at least config.MinBootstrapExpiryMargin. Not ok while
// the record window was never read.
func (m *bootstrapMargin) margin(ctx context.Context) (time.Duration, bool) {
	if m.fixed > 0 {
		return max(m.fixed, config.MinBootstrapExpiryMargin), true
	}
	now := m.now()
	m.mu.Lock()
	blocks, at := m.blocks, m.readAt
	m.mu.Unlock()
	if blocks == 0 || now.Sub(at) >= recordWindowRefresh {
		if params, err := m.chain.QueryDispatchParams(ctx); err == nil && params.GetRecordDeadlineBlocks() > 0 {
			blocks = params.GetRecordDeadlineBlocks()
			m.mu.Lock()
			m.blocks, m.readAt = blocks, now
			m.mu.Unlock()
		}
	}
	if blocks == 0 {
		return 0, false
	}
	if blocks > uint64(math.MaxInt64/2/int64(m.interval)) {
		return math.MaxInt64, true
	}
	return max(2*time.Duration(blocks)*m.interval, config.MinBootstrapExpiryMargin), true
}

// without is the part of a that is left out of an offer made now: the bootstrap funds from margin
// before their end on, or 0. The parameter is only read for a Worker that has such funds.
func (m *bootstrapMargin) without(ctx context.Context, a *chaincli.BondAdmission) uint64 {
	if a.Bootstrap == 0 {
		return 0
	}
	if m == nil {
		return a.Bootstrap
	}
	margin, ok := m.margin(ctx)
	if !ok || a.BootstrapEnd > math.MaxInt64 {
		return a.Bootstrap
	}
	if left := time.Unix(int64(a.BootstrapEnd), 0).Sub(m.now()); left > margin {
		return 0
	}
	return a.Bootstrap
}
