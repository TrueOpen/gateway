package app

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"runtime/debug"

	nexusv1 "github.com/TrueOpen/nexus/gen/trueopen/nexus/v1"
	"github.com/TrueOpen/nexus/internal/chaincli"
	"github.com/TrueOpen/nexus/internal/checksender"
	"github.com/TrueOpen/nexus/internal/config"
	"github.com/TrueOpen/nexus/internal/dispatcher"
	"github.com/TrueOpen/nexus/internal/ingress"
	"github.com/TrueOpen/nexus/internal/kv"
	"github.com/TrueOpen/nexus/internal/opsmetrics"
	"github.com/TrueOpen/nexus/internal/signer"
)

// maxCheckInputBytes bounds an input file of check_sender.orders.
const maxCheckInputBytes = 32 << 20

// startableCheckSender is newCheckSender for a Builder that starts in any case: a fault of
// check_sender costs it the check orders, not the orders of its users.
func startableCheckSender(cfg config.Config, builder string, task, hub chaincli.Client, waiting dispatcher.CheckOrders, store kv.Store, metrics *opsmetrics.Registry, log *slog.Logger) *checksender.Sender {
	return checkSenderOrNone(log, metrics, func() (*checksender.Sender, error) {
		return newCheckSender(cfg, builder, task, hub, waiting, store, metrics, log)
	})
}

func checkSenderOrNone(log *slog.Logger, metrics *opsmetrics.Registry, build func() (*checksender.Sender, error)) (s *checksender.Sender) {
	defer func() {
		if p := recover(); p != nil {
			s = nil
			checkSenderOff(log, metrics, fmt.Errorf("panic: %v\n%s", p, debug.Stack()))
		}
	}()
	s, err := build()
	if err != nil {
		checkSenderOff(log, metrics, err)
		return nil
	}
	return s
}

func checkSenderOff(log *slog.Logger, metrics *opsmetrics.Registry, err error) {
	metrics.Inc(opsmetrics.CounterCheckOrders, "misconfigured")
	log.Error("check orders are off until the next start; other orders go on", "alert", checksender.Alert, "reason", "misconfigured", "err", err)
}

// newCheckSender builds the sender of check orders, nil when check_sender is off.
func newCheckSender(cfg config.Config, builder string, task, hub chaincli.Client, waiting dispatcher.CheckOrders, store kv.Store, metrics *opsmetrics.Registry, log *slog.Logger) (*checksender.Sender, error) {
	c := cfg.CheckSender
	if !c.Enabled {
		return nil, nil
	}
	if err := cfg.ValidateCheckSender(); err != nil {
		return nil, err
	}
	if waiting == nil {
		return nil, errors.New("check_sender: the chain client does not read admission checks")
	}
	password, err := os.ReadFile(c.PasswordFile)
	if err != nil {
		return nil, fmt.Errorf("check_sender.password_file: %w", err)
	}
	key, err := signer.LoadKeystoreFile(c.KeyFile, bytes.TrimRight(password, "\r\n"), cfg.Identity.Bech32Prefix)
	if err != nil {
		return nil, fmt.Errorf("check_sender.key_file: %w", err)
	}
	inputs := map[string][]byte{}
	for _, o := range c.Orders {
		info, err := os.Stat(o.InputFile)
		if err != nil {
			return nil, fmt.Errorf("check_sender input of model %s: %w", o.ModelID, err)
		}
		if info.Size() > maxCheckInputBytes {
			return nil, fmt.Errorf("check_sender input of model %s has %d bytes, more than %d", o.ModelID, info.Size(), maxCheckInputBytes)
		}
		if inputs[o.ModelID], err = os.ReadFile(o.InputFile); err != nil {
			return nil, fmt.Errorf("check_sender input of model %s: %w", o.ModelID, err)
		}
	}
	return checksender.New(checksender.Config{
		Settings: c, Account: cfg.Dispatch.AdmissionCheckAccount, Builder: builder, ChainID: cfg.Chain.ChainID,
		Inputs: inputs, Key: key, Task: task, Hub: hub, Waiting: waiting, Store: store, Metrics: metrics, Log: log,
	})
}

// checkSenderModule runs s, whose orders come in through ing.
func checkSenderModule(s *checksender.Sender, ing *ingress.Server, chunkBytes int) module {
	s.SetSubmit(func(ctx context.Context, header *nexusv1.OpenTaskHeader, input []byte) error {
		_, err := ing.OpenTaskLocally(ctx, header, input, chunkBytes)
		return err
	})
	return module{"check-sender", s.Start, s.Stop}
}
