package dispatchstream

import (
	"context"
	"errors"
	"testing"

	nexusv1 "github.com/TrueOpen/nexus/gen/trueopen/nexus/v1"
	taskv1 "github.com/TrueOpen/nexus/gen/trueopen/task/v1"
)

func attestedOfferFrame(label string) *nexusv1.DispatchStreamFrameV1 {
	return &nexusv1.DispatchStreamFrameV1{Message: &nexusv1.DispatchStreamFrameV1_Offer{Offer: &nexusv1.DispatchOfferV1{
		Ticket: &taskv1.DispatchTicketV1{TaskId: hash32(label), IssueHeight: 7, AnswerByMs: 9},
	}}}
}

// An offer whose ticket carries the input attestation fields goes only to a stream that declared
// them; for any other it is neither queued nor kept, and the rest of the batch goes on.
func TestAttestedOfferNeedsTheDeclaration(t *testing.T) {
	h := newHarness(t)
	s := h.connect(cortexA, "1")
	if h.hub.AttestsInput(cortexA) || h.hub.AttestsInput(cortexB) {
		t.Fatal("input attestation without a declaration")
	}
	err := h.hub.SendBatch(context.Background(), cortexA, []*nexusv1.DispatchStreamFrameV1{attestedOfferFrame("a"), offer("plain")})
	if !errors.Is(err, ErrAttestationUndeclared) {
		t.Fatalf("attested offer to an undeclared stream = %v", err)
	}
	if got := offerLabelOf(t, s.stream.nextBusiness(t)); got != offerLabelOf(t, offer("plain")) {
		t.Fatalf("first offer sent = %s, want the plain one", got)
	}
	waitPending(t, h, cortexA, 1)
	s.stream.close()
	s.wait(t)
	h.waitConn(cortexA, false)

	h.attests = true
	s = h.connect(cortexA, "2")
	if !h.hub.AttestsInput(cortexA) {
		t.Fatal("the declaration was not kept")
	}
	s.stream.nextBusiness(t) // the replay of the plain offer
	if err := h.hub.Send(context.Background(), cortexA, attestedOfferFrame("b")); err != nil {
		t.Fatal(err)
	}
	if s.stream.nextBusiness(t).GetOffer().GetTicket().GetIssueHeight() != 7 {
		t.Fatal("the attested offer was not sent")
	}
	waitPending(t, h, cortexA, 2)
	s.stream.close()
	s.wait(t)
	h.waitConn(cortexA, false)

	// A Cortex that comes back without the declaration is not sent the unacknowledged one again.
	h.attests = false
	s = h.connect(cortexA, "3")
	if s.stream.nextBusiness(t).GetOffer().GetTicket().GetIssueHeight() != 0 {
		t.Fatal("the attested offer was replayed to an undeclared stream")
	}
	waitPending(t, h, cortexA, 1)
}

// The same holds for an offer stored before a restart of the Builder.
func TestAttestedOfferIsNotReplayedUndeclaredAfterRestart(t *testing.T) {
	h := newHarness(t)
	h.attests = true
	h.connect(cortexA, "1")
	if err := h.hub.Send(context.Background(), cortexA, attestedOfferFrame("a")); err != nil {
		t.Fatal(err)
	}
	h2 := newHarnessOn(t, h.store, h.keys)
	waitPending(t, h2, cortexA, 1)
	h2.connect(cortexA, "2")
	waitPending(t, h2, cortexA, 0)
}

// The notice that a ticket's input is still missing is taken, unsigned, from a stream that declared
// input attestation; on any other it is a message the Cortex may not send.
func TestInputPendingNeedsTheDeclaration(t *testing.T) {
	pending := func() *nexusv1.DispatchStreamFrameV1 {
		return &nexusv1.DispatchStreamFrameV1{Message: &nexusv1.DispatchStreamFrameV1_InputPending{
			InputPending: &nexusv1.DispatchInputPendingV1{TaskId: hash32("task"), DispatchTicketHash: hash32("ticket")}}}
	}
	h := newHarness(t)
	h.attests = true
	s := h.connect(cortexA, "1")
	cursor := s.send(pending())
	if got := s.stream.nextAck(t); got != cursor {
		t.Fatalf("ack = %d, want %d", got, cursor)
	}
	if kinds := h.sinks.kinds(); len(kinds) != 1 || kinds[0] != "input_pending" {
		t.Fatalf("routed %v", kinds)
	}
	h.attests = false
	s = h.connect(cortexB, "2")
	s.send(pending())
	if err := s.wait(t); !errors.Is(err, ErrProtocol) {
		t.Fatalf("input pending on an undeclared stream ended it with %v", err)
	}
}
