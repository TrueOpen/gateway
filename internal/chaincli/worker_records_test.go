package chaincli

import (
	"errors"
	"reflect"
	"testing"

	"connectrpc.com/connect"

	sharedv1 "github.com/TrueOpen/nexus/gen/trueopen/shared/v1"
	taskv1 "github.com/TrueOpen/nexus/gen/trueopen/task/v1"
)

func recordedItem(height uint64, winner string) *taskv1.SubscribeRoleEventsResponse {
	return &taskv1.SubscribeRoleEventsResponse{Item: &taskv1.SubscribeRoleEventsResponse_Event{Event: &taskv1.TaskEvent{
		Cursor: "r", ChainHeight: height, TaskId: testTaskIDBytes,
		Code: sharedv1.ProtocolEventCodeV1_PROTOCOL_EVENT_CODE_V1_DISPATCH_RECORDED,
		Payload: &taskv1.TaskProtocolEventPayloadV1{TypedEvent: &taskv1.TaskProtocolEventPayloadV1_DispatchRecorded{
			DispatchRecorded: &taskv1.EventDispatchRecorded{
				SessionId: mustHash32("51"), TaskId: testTaskIDBytes, OrderSequence: 3, Builder: testBuilder, WinnerWorker: winner,
				DispatchRecordHash: mustHash32("a1"), DispatchTicketHash: mustHash32("a2"), ReservedAmount: amount("70"),
			},
		}},
	}}}
}

func TestConsumeWorkerRecords(t *testing.T) {
	checkpoint := &taskv1.SubscribeRoleEventsResponse{Item: &taskv1.SubscribeRoleEventsResponse_Checkpoint{Checkpoint: &sharedv1.StreamCheckpoint{Cursor: "c", ChainHeight: 202}}}
	var got []WorkerRecord
	collect := func(r WorkerRecord) { got = append(got, r) }
	stream := &fakeRoleStream{items: []*taskv1.SubscribeRoleEventsResponse{recordedItem(201, testWorkerAddr), checkpoint}}
	if err := consumeWorkerRecords(testWorkerAddr, stream, collect); err == nil {
		t.Fatal("an ended stream returned no error")
	}
	want := []WorkerRecord{{Height: 201, TaskID: testTaskIDHex, Builder: testBuilder}, {Height: 202}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("records = %+v, want %+v", got, want)
	}

	got = nil
	stream = &fakeRoleStream{items: []*taskv1.SubscribeRoleEventsResponse{recordedItem(201, "trueopen1another")}}
	if err := consumeWorkerRecords(testWorkerAddr, stream, collect); err == nil || len(got) != 0 {
		t.Fatalf("a record of another Worker: err %v, records %+v", err, got)
	}

	stream = &fakeRoleStream{err: connect.NewError(connect.CodeOutOfRange, errors.New("pruned"))}
	if err := consumeWorkerRecords(testWorkerAddr, stream, collect); !errors.Is(err, ErrWorkerRecordsGone) {
		t.Fatalf("err = %v, want ErrWorkerRecordsGone", err)
	}
	stream = &fakeRoleStream{err: connect.NewError(connect.CodeUnavailable, errors.New("down"))}
	if err := consumeWorkerRecords(testWorkerAddr, stream, collect); err == nil || errors.Is(err, ErrWorkerRecordsGone) {
		t.Fatalf("err = %v, want an error that is tried again", err)
	}
}
