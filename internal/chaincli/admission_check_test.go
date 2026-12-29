package chaincli_test

import (
	"context"
	"encoding/hex"
	"errors"
	"reflect"
	"strconv"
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
	// A block passes between two requests, and a page token holds only at the height of its page.
	s.height++
	height := s.height
	if at := req.Header().Get("x-cosmos-block-height"); at != "" {
		height, _ = strconv.Atoi(at)
	}
	page := 0
	if token := req.Msg.GetPage().GetPageToken(); len(token) == 2 {
		if s.lost > 0 || int(token[1]) != height {
			s.lost--
			return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("page_token does not match the query height"))
		}
		page = int(token[0])
	}
	out := &hubv1.QueryAdmissionChecksResponse{Checks: s.checks[page], Page: &sharedv1.QueryPageResponseV1{}}
	if page+1 < len(s.checks) {
		out.Page.NextPageToken = []byte{byte(page + 1), byte(height)}
	}
	resp := connect.NewResponse(out)
	resp.Header().Set("x-cosmos-block-height", strconv.Itoa(height))
	return resp, nil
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

// More Workers wait than one page holds, and blocks pass while the pages are read.
func TestWaitingAdmissionChecksOverManyPages(t *testing.T) {
	model := make([]byte, 32)
	model[0] = 1
	pages := func(n int) (checks [][]*hubv1.AdmissionCheckState, operators []string) {
		for i := range n {
			if i%100 == 0 {
				checks = append(checks, nil)
			}
			operators = append(operators, "worker"+strconv.Itoa(i))
			checks[len(checks)-1] = append(checks[len(checks)-1], &hubv1.AdmissionCheckState{
				OperatorAddress: operators[i], ModelId: model, Status: hubv1.AdmissionCheckStatus_ADMISSION_CHECK_STATUS_PENDING,
			})
		}
		return checks, operators
	}
	for name, tc := range map[string]struct {
		workers, lost, want int
		fails               bool
	}{
		"three pages":                     {workers: 250, want: 250},
		"the height is gone twice":        {workers: 250, lost: 2, want: 250},
		"the height is gone every time":   {workers: 250, lost: 3, fails: true},
		"a longer list than is ever read": {workers: 10_050, want: 10_000},
	} {
		t.Run(name, func(t *testing.T) {
			checks, operators := pages(tc.workers)
			stub := &hubQueryStub{checks: checks, lost: tc.lost}
			got, err := newWiredResolver(t, stub).(chaincli.AdmissionCheckReader).QueryWaitingAdmissionChecks(context.Background(), hex.EncodeToString(model))
			if tc.fails {
				if err == nil {
					t.Fatalf("read %d Workers", len(got))
				}
				return
			}
			if err != nil || !reflect.DeepEqual(got, operators[:tc.want]) {
				t.Fatalf("read %d Workers, want %d: %v", len(got), tc.want, err)
			}
		})
	}
}
