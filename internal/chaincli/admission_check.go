package chaincli

import (
	"context"
	"encoding/hex"
	"fmt"

	"connectrpc.com/connect"

	hubv1 "github.com/TrueOpen/nexus/gen/trueopen/hub/v1"
	sharedv1 "github.com/TrueOpen/nexus/gen/trueopen/shared/v1"
)

// AdmissionCheckReader is implemented by clients that can read who waits for an admission check.
type AdmissionCheckReader interface {
	// QueryWaitingAdmissionChecks returns the operators whose check of the model is PENDING.
	QueryWaitingAdmissionChecks(ctx context.Context, modelID string) ([]string, error)
}

const (
	admissionCheckPageLimit = 100
	maxAdmissionCheckPages  = 100
	admissionCheckReads     = 3
	blockHeightHeader       = "x-cosmos-block-height"
)

// QueryWaitingAdmissionChecks pages hub.v1.Query/AdmissionChecks. A page token holds only at the
// height of its page, so every page is read at the height of the first, and the list is read again
// when the chain node no longer answers at that height. The answer is as old as its first page: the
// chain refuses the record of a Worker whose check has started or ended since, which is why a Worker
// gets one check order at a time.
func (c *client) QueryWaitingAdmissionChecks(ctx context.Context, modelID string) ([]string, error) {
	var err error
	for read := 0; read < admissionCheckReads; read++ {
		var waiting []string
		var paged bool
		if waiting, paged, err = c.waitingAdmissionChecks(ctx, modelID); err == nil {
			return waiting, nil
		}
		if !paged || ctx.Err() != nil {
			break
		}
	}
	return nil, err
}

// waitingAdmissionChecks reads the list once; paged tells that it failed after its first page. A
// list longer than maxAdmissionCheckPages is cut there: the Workers read so far can be checked.
func (c *client) waitingAdmissionChecks(ctx context.Context, modelID string) (waiting []string, paged bool, err error) {
	var token []byte
	height := ""
	for page := 0; page < maxAdmissionCheckPages; page++ {
		req := connect.NewRequest(&hubv1.QueryAdmissionChecksRequest{
			Status: hubv1.AdmissionCheckStatus_ADMISSION_CHECK_STATUS_PENDING,
			Page:   &sharedv1.QueryPageRequestV1{Limit: admissionCheckPageLimit, PageToken: token},
		})
		if height != "" {
			req.Header().Set(blockHeightHeader, height)
		}
		resp, err := c.hubQuery.AdmissionChecks(ctx, req)
		if err != nil {
			return nil, page > 0, applicationQueryError("admission checks", err)
		}
		for _, row := range resp.Msg.GetChecks() {
			if row.GetStatus() != hubv1.AdmissionCheckStatus_ADMISSION_CHECK_STATUS_PENDING {
				return nil, false, fmt.Errorf("query admission checks: a row of another status in the answer")
			}
			if hex.EncodeToString(row.GetModelId()) == modelID {
				waiting = append(waiting, row.GetOperatorAddress())
			}
		}
		if token = resp.Msg.GetPage().GetNextPageToken(); len(token) == 0 {
			break
		}
		if height == "" {
			height = resp.Header().Get(blockHeightHeader)
		}
	}
	return waiting, false, nil
}
