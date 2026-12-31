package chaincli

import (
	"context"
	"fmt"
	"strings"

	"connectrpc.com/connect"

	taskv1 "github.com/TrueOpen/nexus/gen/trueopen/task/v1"
)

// WorkerFreeze says whether the chain limits the open orders of one Worker, and how many it has.
type WorkerFreeze struct {
	// Limited is set while the pay of the Worker is frozen or a review case of it is not closed:
	// the chain then refuses an order above task params verification.freeze_inflight_cap.
	Limited bool
	// OpenOrders is what the chain counts towards that number.
	OpenOrders uint32
}

// WorkerFreezeReader is implemented by clients that can read the open order limit of a freeze.
type WorkerFreezeReader interface {
	// QueryFreezeInflightCap reads verification.freeze_inflight_cap; 0 on a chain without the
	// freeze rule.
	QueryFreezeInflightCap(ctx context.Context) (uint32, error)
	QueryWorkerFreeze(ctx context.Context, operator string) (WorkerFreeze, error)
}

// QueryFreezeInflightCap reads verification.freeze_inflight_cap from the task parameters.
func (c *client) QueryFreezeInflightCap(ctx context.Context) (uint32, error) {
	resp, err := c.taskQuery.Params(ctx, connect.NewRequest(&taskv1.QueryTaskParamsRequest{}))
	if err != nil {
		return 0, applicationQueryError("task params", err)
	}
	v := resp.Msg.GetParams().GetVerification()
	if v.GetFreezeRule() == 0 {
		return 0, nil
	}
	return v.GetFreezeInflightCap(), nil
}

// QueryWorkerFreeze reads task.v1.Query/WorkerFreeze.
func (c *client) QueryWorkerFreeze(ctx context.Context, operator string) (WorkerFreeze, error) {
	if operator == "" || strings.TrimSpace(operator) != operator {
		return WorkerFreeze{}, fmt.Errorf("query worker freeze: operator is empty or padded")
	}
	resp, err := c.taskQuery.WorkerFreeze(ctx, connect.NewRequest(&taskv1.QueryWorkerFreezeRequest{Worker: operator}))
	if err != nil {
		return WorkerFreeze{}, applicationQueryError("worker freeze", err)
	}
	return WorkerFreeze{
		Limited:    resp.Msg.GetFreeze() != nil || len(resp.Msg.GetReviewCaseIds()) != 0,
		OpenOrders: resp.Msg.GetWatchedOrders(),
	}, nil
}

// QueryFreezeInflightCap of the stub reports no limit.
func (c *stubClient) QueryFreezeInflightCap(context.Context) (uint32, error) { return 0, nil }

// QueryWorkerFreeze of the stub reports no freeze.
func (c *stubClient) QueryWorkerFreeze(context.Context, string) (WorkerFreeze, error) {
	return WorkerFreeze{}, nil
}
