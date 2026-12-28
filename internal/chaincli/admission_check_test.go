package chaincli_test

import (
	"context"
	"encoding/hex"
	"errors"
	"reflect"
	"testing"

	"connectrpc.com/connect"

	hubv1 "github.com/TrueOpen/nexus/gen/trueopen/hub/v1"
	sharedv1 "github.com/TrueOpen/nexus/gen/trueopen/shared/v1"
	"github.com/TrueOpen/nexus/internal/chaincli"
)

func (s *hubQueryStub) AdmissionChecks(
	_ context.Context, req *connect.Request[hubv1.QueryAdmissionChecksRequest],
) (*connect.Response[hubv1.QueryAdmissionChecksResponse], error) {
	if s.checks == nil {
		return s.UnimplementedQueryHandler.AdmissionChecks(context.Background(), req)
	}
	if req.Msg.GetStatus() != hubv1.AdmissionCheckStatus_ADMISSION_CHECK_STATUS_PENDING {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("status"))
	}
	page := 0
	if token := req.Msg.GetPage().GetPageToken(); len(token) == 1 {
		page = int(token[0])
	}
	out := &hubv1.QueryAdmissionChecksResponse{Checks: s.checks[page], Page: &sharedv1.QueryPageResponseV1{}}
	if page+1 < len(s.checks) {
		out.Page.NextPageToken = []byte{byte(page + 1)}
	}
	return connect.NewResponse(out), nil
}

func TestWaitingAdmissionChecks(t *testing.T) {
	model, other := make([]byte, 32), make([]byte, 32)
	model[0], other[0] = 1, 2
	row := func(operator string, model []byte) *hubv1.AdmissionCheckState {
		return &hubv1.AdmissionCheckState{OperatorAddress: operator, ModelId: model, Status: hubv1.AdmissionCheckStatus_ADMISSION_CHECK_STATUS_PENDING}
	}
	stub := &hubQueryStub{checks: [][]*hubv1.AdmissionCheckState{{row("a", model), row("b", other)}, {row("c", model)}}}
	read := func() ([]string, error) {
		return newWiredResolver(t, stub).(chaincli.AdmissionCheckReader).QueryWaitingAdmissionChecks(context.Background(), hex.EncodeToString(model))
	}
	got, err := read()
	if err != nil || !reflect.DeepEqual(got, []string{"a", "c"}) {
		t.Fatalf("waiting = %v, %v", got, err)
	}
	stub.checks[1][0].Status = hubv1.AdmissionCheckStatus_ADMISSION_CHECK_STATUS_TESTING
	if got, err := read(); err == nil {
		t.Fatalf("a row of another status was taken: %v", got)
	}
	stub.checks = nil
	if got, err := read(); err == nil {
		t.Fatalf("a chain without the query answered %v", got)
	}
}
