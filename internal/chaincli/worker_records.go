package chaincli

import (
	"context"
	"errors"
	"fmt"

	"connectrpc.com/connect"

	sharedv1 "github.com/TrueOpen/nexus/gen/trueopen/shared/v1"
	taskv1 "github.com/TrueOpen/nexus/gen/trueopen/task/v1"
)

// ErrWorkerRecordsGone means the chain node no longer keeps the blocks a follow was to start at.
var ErrWorkerRecordsGone = errors.New("chaincli: worker records no longer kept by the node")

// WorkerRecord is one item of FollowWorkerRecords. With a TaskID it is a dispatch the chain recorded
// at Height for the Worker, by any Builder. Without one it says that every record up to and
// including Height was delivered.
type WorkerRecord struct {
	Height  uint64
	TaskID  string
	Builder string
}

// WorkerRecordFollower is implemented by clients that can follow the dispatches recorded for one
// Worker, whichever Builder dispatched them. The session streams carry this Builder's sessions only.
type WorkerRecordFollower interface {
	// FollowWorkerRecords delivers the dispatches recorded for worker from fromHeight on, in chain
	// order, until ctx ends or the stream breaks; it always returns an error. The error wraps
	// ErrWorkerRecordsGone when the node no longer keeps fromHeight. Nothing is stored: a caller that
	// goes on after an error names the height it wants to go on from.
	FollowWorkerRecords(ctx context.Context, worker string, fromHeight uint64, deliver func(WorkerRecord)) error
}

var _ WorkerRecordFollower = (*client)(nil)

// FollowWorkerRecords implements WorkerRecordFollower with task.v1.TaskEventService/SubscribeRoleEvents:
// the chain addresses DISPATCH_RECORDED to the winner in its Worker role.
func (c *client) FollowWorkerRecords(ctx context.Context, worker string, fromHeight uint64, deliver func(WorkerRecord)) error {
	if c.taskEvents == nil {
		return errors.New("task event gRPC client is not configured")
	}
	stream, err := c.taskEvents.SubscribeRoleEvents(ctx, connect.NewRequest(&taskv1.SubscribeRoleEventsRequest{
		OperatorAddress: worker,
		TargetRole:      sharedv1.EventRole_EVENT_ROLE_WORKER,
		Codes:           []sharedv1.ProtocolEventCodeV1{sharedv1.ProtocolEventCodeV1_PROTOCOL_EVENT_CODE_V1_DISPATCH_RECORDED},
		FromHeight:      max(fromHeight, 1),
	}))
	if err != nil {
		return workerRecordsError(err)
	}
	defer func() { _ = stream.Close() }()
	return consumeWorkerRecords(worker, stream, deliver)
}

func consumeWorkerRecords(worker string, stream roleEventStream, deliver func(WorkerRecord)) error {
	for stream.Receive() {
		response := stream.Msg()
		if checkpoint := response.GetCheckpoint(); checkpoint != nil {
			if checkpoint.GetChainHeight() == 0 {
				return errors.New("follow worker records: checkpoint without a chain height")
			}
			deliver(WorkerRecord{Height: checkpoint.GetChainHeight()})
			continue
		}
		event := response.GetEvent()
		if event == nil {
			return errors.New("follow worker records: response item is required")
		}
		mapped, err := roleEventToChainEvent(event)
		if err != nil {
			return fmt.Errorf("follow worker records: %w", err)
		}
		recorded, ok := mapped.Typed.(DispatchRecorded)
		if !ok || recorded.WinnerWorker != worker || recorded.TaskID == "" || recorded.Builder == "" {
			return fmt.Errorf("follow worker records: event %s is not a dispatch recorded for the worker", mapped.EventCode)
		}
		deliver(WorkerRecord{Height: event.GetChainHeight(), TaskID: recorded.TaskID, Builder: recorded.Builder})
	}
	if err := stream.Err(); err != nil {
		return workerRecordsError(err)
	}
	return errors.New("worker record stream ended")
}

func workerRecordsError(err error) error {
	if connect.CodeOf(err) == connect.CodeOutOfRange {
		return fmt.Errorf("%w: %w", ErrWorkerRecordsGone, err)
	}
	return fmt.Errorf("follow worker records: %w", err)
}
