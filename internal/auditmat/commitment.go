package auditmat

import (
	"context"

	"connectrpc.com/connect"

	nexusv1 "github.com/TrueOpen/nexus/gen/trueopen/nexus/v1"
)

// SubmitMaterialCommitment is not served yet: the answer is the one of a
// gateway built before the call existed.
func (s *Service) SubmitMaterialCommitment(context.Context, *connect.Request[nexusv1.SubmitMaterialCommitmentRequestV1]) (*connect.Response[nexusv1.SubmitMaterialCommitmentResponseV1], error) {
	return nil, connect.NewError(connect.CodeUnimplemented, nil)
}
