package app

import (
	"context"
	"errors"
	"log/slog"
	"testing"

	"github.com/TrueOpen/nexus/internal/attempt"
	"github.com/TrueOpen/nexus/internal/config"
	"github.com/TrueOpen/nexus/internal/coordinator"
	"github.com/TrueOpen/nexus/internal/handraise"
	"github.com/TrueOpen/nexus/internal/servicekey"
)

// dispatch.billing_demotion.enabled builds the C6 anomaly tracker on the production order path
// and hands it to the dispatcher as its BillingDemoter; off (the default) builds neither.
func TestC6BillingDemotionWiredOnOrderPath(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		f := newWiringFixture(t)
		chain := &orderChain{wiringChain: f.chain}
		log := slog.New(slog.DiscardHandler)
		attempts, err := attempt.New(f.store, servicekey.Static(f.builder, 1), log)
		if err != nil {
			t.Fatal(err)
		}
		cfg := config.Load().Dispatch
		if cfg.BillingDemotion.Enabled {
			t.Fatal("billing_demotion must default to off")
		}
		cfg.BillingDemotion.Enabled = enabled
		deps := orderDispatchDeps{
			ChainID: wiringChainID, BuilderAddress: f.builder.Address(), Config: cfg, InputChunkBytes: 1024,
			Signer: f.ring, Store: f.store, TaskChain: chain, HubChain: chain, Direct: f.d,
			Records: coordinator.NewRecordSubmitter(log, chain, f.builder, config.ChainConfig{ChainID: wiringChainID}, nil),
			Keys:    handraise.ChainServiceKeys{Resolver: chain, AddressPrefix: wiringPrefix, Ring: f.ring}, Observer: nopOrderObserver{}, Tasks: nopOrderObserver{}, Held: nopHeld{}, Attempts: attempts, Log: log,
		}
		if _, err := newOrderDispatch(context.Background(), deps); (err != nil) != enabled {
			t.Fatalf("enabled=%v without allow_off_draw_order: %v", enabled, err)
		}
		deps.Config.AllowOffDrawOrder = true
		// Not on a chain that penalizes a changed order of Workers, nor while that is unknown.
		for _, set := range []func(){func() { chain.drawFault = 7 }, func() { chain.drawFault, chain.stakeErr = 0, errors.New("down") }} {
			set()
			if _, err := newOrderDispatch(context.Background(), deps); (err != nil) != enabled {
				t.Fatalf("enabled=%v with gateway_fault_draw_height %d, read error %v: %v", enabled, chain.drawFault, chain.stakeErr, err)
			}
		}
		chain.stakeErr = nil
		od, err := newOrderDispatch(context.Background(), deps)
		if err != nil {
			t.Fatal(err)
		}
		if (od.BillingTracker != nil) != enabled {
			t.Fatalf("enabled=%v: tracker %v", enabled, od.BillingTracker)
		}
		if enabled {
			if mult, paused := od.BillingTracker.WorkerBillingPriority("m", "w", 1); mult != 10_000 || paused {
				t.Fatalf("fresh tracker priority %d paused=%v", mult, paused)
			}
		}
	}
}
