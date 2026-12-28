package dispatcher

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"

	taskv1 "github.com/TrueOpen/nexus/gen/trueopen/task/v1"
	"github.com/TrueOpen/nexus/internal/dispatchdraw"
)

// CheckOrders lists the Workers that wait for the chain's admission check.
type CheckOrders interface {
	// Waiting returns the operators that wait for a check order of the model.
	Waiting(ctx context.Context, modelID string) ([]string, error)
}

// checkDrawer is a Drawer that can draw among the waiting Workers (dispatchdraw.Drawer).
type checkDrawer interface {
	DrawCheck(ctx context.Context, sessionID [32]byte, sequence, earliestSubmitHeight uint64, profile dispatchdraw.Profile, maxAttempts uint32, waiting []string) (*dispatchdraw.Draw, error)
}

// isCheckOrder tells whether o is a check order: one of the account that pays for them. No other
// order goes to a Worker that waits for its check.
func (d *Dispatcher) isCheckOrder(o *taskv1.TaskOrderV3) bool {
	account := d.cfg.Dispatch.AdmissionCheckAccount
	return account != "" && d.cfg.CheckOrders != nil && o.GetUserAddress() == account
}

// draw draws the order's candidates.
func (d *Dispatcher) draw(ctx context.Context, o *taskv1.TaskOrderV3, sequence uint64, profile dispatchdraw.Profile, maxAttempts uint32) (*dispatchdraw.Draw, error) {
	session, esh := [32]byte(o.GetSessionId()), o.GetEarliestSubmitHeight()
	if !d.isCheckOrder(o) {
		return d.cfg.Drawer.Draw(ctx, session, sequence, esh, profile, maxAttempts)
	}
	drawer, ok := d.cfg.Drawer.(checkDrawer)
	if !ok {
		return nil, errors.New("the drawer draws no check orders")
	}
	waiting, err := d.cfg.CheckOrders.Waiting(ctx, hex.EncodeToString(o.GetModelId()))
	if err != nil {
		return nil, fmt.Errorf("read the Workers that wait for their check: %w", err)
	}
	if len(waiting) == 0 {
		return nil, fmt.Errorf("%w: no Worker waits for its check", dispatchdraw.ErrNoCapacity)
	}
	return drawer.DrawCheck(ctx, session, sequence, esh, profile, maxAttempts, waiting)
}
