package dispatcher

import (
	"fmt"

	taskv1 "github.com/TrueOpen/nexus/gen/trueopen/task/v1"
)

// checkInputHeld refuses an accept that attests the input of a ticket that did not ask for it: the
// chain takes no record with one.
func checkInputHeld(ticket *taskv1.DispatchTicketV1, m *taskv1.DispatchAcceptV1) error {
	if m.GetInputHeld() && ticket.GetIssueHeight() == 0 {
		return fmt.Errorf("%w: input_held for ticket %x without issue_height", ErrAnswerInvalid, m.GetDispatchTicketHash())
	}
	return nil
}
