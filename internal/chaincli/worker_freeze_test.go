package chaincli

import (
	"context"
	"errors"
	"testing"

	"connectrpc.com/connect"

	taskv1 "github.com/TrueOpen/nexus/gen/trueopen/task/v1"
	"github.com/TrueOpen/nexus/gen/trueopen/task/v1/taskv1connect"
)

type freezeTaskQuery struct {
	taskv1connect.QueryClient
	params *taskv1.VerificationParamsV1
	freeze *taskv1.QueryWorkerFreezeResponse
	worker string
	err    error
}

func (q *freezeTaskQuery) Params(context.Context, *connect.Request[taskv1.QueryTaskParamsRequest]) (*connect.Response[taskv1.QueryTaskParamsResponse], error) {
	return connect.NewResponse(&taskv1.QueryTaskParamsResponse{Params: &taskv1.TaskParamsV1{Verification: q.params}}), q.err
}

func (q *freezeTaskQuery) WorkerFreeze(_ context.Context, req *connect.Request[taskv1.QueryWorkerFreezeRequest]) (*connect.Response[taskv1.QueryWorkerFreezeResponse], error) {
	q.worker = req.Msg.GetWorker()
	return connect.NewResponse(q.freeze), q.err
}

func TestQueryWorkerFreeze(t *testing.T) {
	ctx := context.Background()
	for name, tc := range map[string]struct {
		freeze *taskv1.QueryWorkerFreezeResponse
		want   WorkerFreeze
	}{
		"nothing":           {&taskv1.QueryWorkerFreezeResponse{}, WorkerFreeze{}},
		"frozen":            {&taskv1.QueryWorkerFreezeResponse{Freeze: &taskv1.WorkerFreezeState{}, WatchedOrders: 4}, WorkerFreeze{Limited: true, OpenOrders: 4}},
		"under review":      {&taskv1.QueryWorkerFreezeResponse{ReviewCaseIds: []uint64{7}, WatchedOrders: 1}, WorkerFreeze{Limited: true, OpenOrders: 1}},
		"over, orders open": {&taskv1.QueryWorkerFreezeResponse{WatchedOrders: 9}, WorkerFreeze{OpenOrders: 9}},
	} {
		q := &freezeTaskQuery{freeze: tc.freeze}
		if got, err := (&client{taskQuery: q}).QueryWorkerFreeze(ctx, "w"); err != nil || got != tc.want || q.worker != "w" {
			t.Errorf("%s: %+v, %v for %q", name, got, err, q.worker)
		}
	}
	failing := &client{taskQuery: &freezeTaskQuery{err: errors.New("endpoint unavailable")}}
	if _, err := failing.QueryWorkerFreeze(ctx, "w"); err == nil {
		t.Error("a failed query gave a freeze")
	}
	if _, err := failing.QueryFreezeInflightCap(ctx); err == nil {
		t.Error("a failed query gave a cap")
	}
	padded := &freezeTaskQuery{freeze: &taskv1.QueryWorkerFreezeResponse{}}
	if _, err := (&client{taskQuery: padded}).QueryWorkerFreeze(ctx, " w"); err == nil || padded.worker != "" {
		t.Error("a padded operator was asked for")
	}
}

func TestQueryFreezeInflightCap(t *testing.T) {
	for _, tc := range []struct {
		params *taskv1.VerificationParamsV1
		want   uint32
	}{{nil, 0}, {&taskv1.VerificationParamsV1{FreezeInflightCap: 20}, 0}, {&taskv1.VerificationParamsV1{FreezeRule: 1, FreezeInflightCap: 20}, 20}} {
		if got, err := (&client{taskQuery: &freezeTaskQuery{params: tc.params}}).QueryFreezeInflightCap(context.Background()); err != nil || got != tc.want {
			t.Errorf("%v: %d, %v", tc.params, got, err)
		}
	}
}
