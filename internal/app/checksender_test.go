package app

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"

	"github.com/TrueOpen/nexus/internal/checksender"
	"github.com/TrueOpen/nexus/internal/config"
	"github.com/TrueOpen/nexus/internal/kv"
	"github.com/TrueOpen/nexus/internal/opsmetrics"
)

type nobodyWaits struct{}

func (nobodyWaits) Waiting(context.Context, string) ([]string, error) { return nil, nil }

// A mistake in check_sender costs the Builder its check orders and nothing else.
func TestAMistakeInCheckSenderDoesNotStopTheBuilder(t *testing.T) {
	hash := strings.Repeat("0a", 32)
	good := config.Load()
	good.Dispatch.AdmissionCheckAccount = "trueopen1account"
	good.CheckSender.Enabled, good.CheckSender.SessionID = true, "0x"+hash
	good.CheckSender.KeyFile, good.CheckSender.PasswordFile = "/nonexistent/key", "/nonexistent/password"
	good.CheckSender.Orders = []config.CheckOrderConfig{{ModelID: hash, ProfileVersion: 1, TaskType: "CHAT", InputFile: "/nonexistent/in", MaxOutputTokens: 64, PriceBid: 1_000_000, MaxFee: 64}}
	if err := good.ValidateCheckSender(); err != nil {
		t.Fatal(err)
	}
	noAccount := good
	noAccount.Dispatch.AdmissionCheckAccount = ""
	for name, tc := range map[string]struct {
		cfg   config.Config
		alert int
	}{"off": {config.Load(), 0}, "no key file": {good, 1}, "no account": {noAccount, 1}} {
		t.Run(name, func(t *testing.T) {
			var out bytes.Buffer
			metrics := opsmetrics.New()
			s := startableCheckSender(tc.cfg, "builder", nil, nil, nobodyWaits{}, kv.NewMemStore(), metrics, slog.New(slog.NewTextHandler(&out, nil)))
			if s != nil || strings.Count(out.String(), checksender.Alert) != tc.alert ||
				metrics.Snapshot().Counters[opsmetrics.CounterCheckOrders]["misconfigured"] != uint64(tc.alert) {
				t.Fatalf("sender %v, log %s", s, out.String())
			}
		})
	}
}

func TestAPanicOfTheCheckSenderDoesNotStopTheStart(t *testing.T) {
	var out bytes.Buffer
	s := checkSenderOrNone(slog.New(slog.NewTextHandler(&out, nil)), opsmetrics.New(), func() (*checksender.Sender, error) { panic("boom") })
	if s != nil || strings.Count(out.String(), checksender.Alert) != 1 || !strings.Contains(out.String(), "boom") {
		t.Fatalf("sender %v, log %s", s, out.String())
	}
}
