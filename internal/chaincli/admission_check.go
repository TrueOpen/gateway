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
)

// QueryWaitingAdmissionChecks pages hub.v1.Query/AdmissionChecks. The answer is as old as its first
// page: the chain refuses the record of a Worker whose check has started or ended since, which is
// why a Worker gets one check order at a time.
func (c *client) QueryWaitingAdmissionChecks(ctx context.Context, modelID string) ([]string, error) {
	var waiting []string
	var token []byte
	for page := 0; page < maxAdmissionCheckPages; page++ {
		resp, err := c.hubQuery.AdmissionChecks(ctx, connect.NewRequest(&hubv1.QueryAdmissionChecksRequest{
			Status: hubv1.AdmissionCheckStatus_ADMISSION_CHECK_STATUS_PENDING,
			Page:   &sharedv1.QueryPageRequestV1{Limit: admissionCheckPageLimit, PageToken: token},
		}))
		if err != nil {
			return nil, applicationQueryError("admission checks", err)
		}
		for _, row := range resp.Msg.GetChecks() {
			if row.GetStatus() != hubv1.AdmissionCheckStatus_ADMISSION_CHECK_STATUS_PENDING {
				return nil, fmt.Errorf("query admission checks: a row of another status in the answer")
			}
			if hex.EncodeToString(row.GetModelId()) == modelID {
				waiting = append(waiting, row.GetOperatorAddress())
			}
		}
		if token = resp.Msg.GetPage().GetNextPageToken(); len(token) == 0 {
			return waiting, nil
		}
	}
	return nil, fmt.Errorf("query admission checks: more than %d pages", maxAdmissionCheckPages)
}
