package ops

import (
	"context"
	"errors"
	"io/fs"
	"log/slog"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/TrueOpen/nexus/internal/opsmetrics"
)

// The values of an intake file.
const (
	IntakeOpen   = "open"
	IntakeClosed = "closed"
)

const intakePollInterval = time.Second

// Intake is the switch that lets this Builder take new orders (dispatch.intake_file), for a machine
// nobody can log in to. Another process of the machine keeps the file. A Builder with a switch
// starts closed and takes orders only after it read IntakeOpen; while the file cannot be read or
// holds anything else, the last value stays.
//
// Closed refuses new work exactly as a drain does, and leaves everything else running. Unlike a
// drain it never ends by itself.
type Intake struct {
	path    string
	metrics *opsmetrics.Registry
	log     *slog.Logger
	open    atomic.Bool
	last    string // the last problem logged
}

// NewIntake reads the file at once. A nil *Intake, from an empty path, is always open.
func NewIntake(path string, metrics *opsmetrics.Registry, log *slog.Logger) *Intake {
	if path == "" {
		return nil
	}
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	i := &Intake{path: path, metrics: metrics, log: log}
	i.read()
	if !i.open.Load() {
		i.log.Info("order intake is closed: no new order is taken until it opens")
	}
	return i
}

// Closed reports whether new work must be refused.
func (i *Intake) Closed() bool { return i != nil && !i.open.Load() }

// Run follows the file until ctx ends.
func (i *Intake) Run(ctx context.Context) {
	if i == nil {
		return
	}
	ticker := time.NewTicker(intakePollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			i.read()
		}
	}
}

func (i *Intake) read() {
	raw, err := os.ReadFile(i.path)
	value := strings.TrimSpace(string(raw))
	switch {
	case errors.Is(err, fs.ErrNotExist):
		i.problem("order intake file is missing; the last value stays")
	case err != nil:
		i.problem("order intake file is not readable; the last value stays")
	case value != IntakeOpen && value != IntakeClosed:
		i.problem("order intake file is neither open nor closed; the last value stays")
	default:
		i.last = ""
		if open := value == IntakeOpen; i.open.Swap(open) != open {
			i.metrics.Inc(opsmetrics.CounterIntakeChanges, value)
			if open {
				i.log.Info("order intake opened: new orders are taken")
			} else {
				i.log.Info("order intake closed: no new order, ticket or takeover; accepted orders go on")
			}
		}
	}
}

func (i *Intake) problem(text string) {
	if i.last != text {
		i.last = text
		i.log.Warn(text, "closed", !i.open.Load())
	}
}
