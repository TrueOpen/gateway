package v1receipt

import (
	"testing"
	"time"

	sharedv1 "github.com/TrueOpen/nexus/gen/trueopen/shared/v1"
	taskv1 "github.com/TrueOpen/nexus/gen/trueopen/task/v1"
	"github.com/TrueOpen/nexus/internal/coordinator"
)

var waitHash = []byte("0123456789abcdef0123456789abcdef")

// waits puts a receipt on chain that waits for the recording Builder until height due.
func (c *fakeChain) waits(taskID string, units, due uint64, image bool) {
	c.workerSelfSubmits(taskID, units)
	c.mu.Lock()
	defer c.mu.Unlock()
	t := c.receipts[taskID]
	t.waiting, t.due, t.outputHash = true, due, waitHash
	if image {
		t.evidence = []*taskv1.EvidenceCommitmentV1{{EvidenceKind: sharedv1.EvidenceKind_EVIDENCE_KIND_WORKER_ANCHOR_OPENING}}
		c.tasks[taskID] = TaskFacts{TaskType: sharedv1.TaskType_TASK_TYPE_IMAGE_GENERATION, SessionID: "s"}
	}
}

func (h *harness) attests() int {
	h.sub.mu.Lock()
	defer h.sub.mu.Unlock()
	return len(h.sub.attests)
}

func (h *harness) mineBlocks(n int) {
	for range n {
		h.chain.mine()
		time.Sleep(15 * time.Millisecond)
	}
}

// A receipt that waits is checked once the output is on disk, and not before.
func TestWaitingReceiptIsCheckedOnlyWithTheOutput(t *testing.T) {
	for _, image := range []bool{true, false} {
		h := newHarness(t, nil)
		h.start()
		id := taskIDOf("wait")
		h.chain.waits(id, 7, 9_000, image)
		h.svc.NoteReceiptOnChain(coordinator.V1ReceiptOnChain{SessionID: "s", TaskID: id, Worker: "w", Primary: true, Height: 101})
		h.eventually("the missing output is noticed", true, func() bool { return h.svc.Stats().WaitsWithoutOutput == 1 })
		h.mineBlocks(40)
		if n := h.attests(); n != 0 {
			t.Fatalf("%d attestations sent without the output", n)
		}
		if s := h.svc.Stats(); s.DebtsOverdueWindow != 0 || s.WaitsWithoutOutput != 1 {
			t.Fatalf("alerts: %+v", s)
		}
		h.files.hold(id, waitHash)
		h.eventually("checked", true, func() bool { ct, _ := h.chainTask(id); return ct.attested })
		ct, _ := h.chainTask(id)
		want := taskv1.BillingCheckStatusV1_BILLING_CHECK_STATUS_V1_PENDING // no outcome of a text order here
		if image {
			want = taskv1.BillingCheckStatusV1_BILLING_CHECK_STATUS_V1_VERIFIED
		}
		if ct.fields.Status != want || ct.fields.Units != 7 || ct.attestCount != 1 {
			t.Fatalf("image %v: %+v", image, ct)
		}
		h.stop()
	}
}

// Fields an earlier version decided before it knew that the receipt waits are made again; a debt
// opened from the chain's event finds the session itself.
func TestWaitingReceiptIgnoresEarlierFields(t *testing.T) {
	h := newHarness(t, nil)
	id := taskIDOf("wait-old-fields")
	h.chain.waits(id, 7, 9_000, true)
	h.files.hold(id, waitHash)
	old := Uncovered(7, "chain_rejected_fields")
	op, err := putJSON(NSAttestDebt, id, &debtRecord{TaskID: id, Verified: true, FirstSeen: 100, Units: 7, Fields: &old, FallbackOnly: true, Rejections: 3})
	if err != nil {
		t.Fatal(err)
	}
	if err := h.store.WriteBatch(op); err != nil {
		t.Fatal(err)
	}
	h.start()
	h.eventually("checked", true, func() bool { ct, _ := h.chainTask(id); return ct.attested })
	if ct, _ := h.chainTask(id); ct.fields.Status != taskv1.BillingCheckStatusV1_BILLING_CHECK_STATUS_V1_VERIFIED {
		t.Fatalf("fields: %+v", ct.fields)
	}
}

// The receipt this Builder holds is refused while the Worker's own waits: it becomes a check.
func TestQueuedReceiptOfAWaitingOneBecomesACheck(t *testing.T) {
	h := newHarness(t, nil)
	id := taskIDOf("wait-queued")
	h.chain.waits(id, 7, 9_000, false)
	h.files.hold(id, waitHash)
	h.start()
	h.enqueue("wait-queued", 7, true)
	h.eventually("checked", true, func() bool { ct, _ := h.chainTask(id); return ct.attested })
}

// An ordinary slow receipt is checked as before, without the statement a chain that knows no
// waiting receipts would refuse; a refunded one is left alone.
func TestOrdinaryAndRefundedReceipts(t *testing.T) {
	h := newHarness(t, nil)
	h.start()
	slow, gone := taskIDOf("slow"), taskIDOf("lapsed")
	h.chain.workerSelfSubmits(slow, 3)
	h.chain.workerSelfSubmits(gone, 3)
	h.chain.mu.Lock()
	h.chain.receipts[gone].lapsed = true
	h.chain.mu.Unlock()
	for _, id := range []string{slow, gone} {
		h.svc.NoteReceiptOnChain(coordinator.V1ReceiptOnChain{SessionID: "s", TaskID: id, Worker: "w", Primary: true, Height: 101})
	}
	h.eventually("both settled", true, func() bool { ct, _ := h.chainTask(slow); return ct.attested && h.svc.Stats().Debts == 0 })
	ct, _ := h.chainTask(slow)
	if ct.delivery != taskv1.ReceiptDeliveryCheckV1_RECEIPT_DELIVERY_CHECK_V1_UNSPECIFIED {
		t.Fatalf("statement sent for an ordinary receipt: %s", ct.delivery)
	}
	if ct, _ := h.chainTask(gone); ct.attested {
		t.Fatal("a refunded receipt was attested")
	}
}

// Only the Builder that recorded the order can check a receipt that waits: the other selected ones
// stop following it, and the recording one goes on until the output is here.
func TestWaitingReceiptIsFollowedByItsRecorder(t *testing.T) {
	h := newHarness(t, nil)
	mine, other := taskIDOf("wait-mine"), taskIDOf("wait-other")
	h.chain.recorders = map[string]string{mine: selfBuilder, other: "trueopen1other"}
	for _, id := range []string{mine, other} {
		h.chain.waits(id, 7, 9_000, true)
	}
	h.start()
	for _, id := range []string{mine, other} {
		h.svc.NoteReceiptOnChain(coordinator.V1ReceiptOnChain{SessionID: "s", TaskID: id, Worker: "w", Height: 101})
	}
	h.mineBlocks(40)
	h.eventually("one is followed", true, func() bool { return h.svc.Stats().Debts == 1 })
	h.files.hold(other, waitHash)
	h.files.hold(mine, waitHash)
	h.eventually("checked", true, func() bool { ct, _ := h.chainTask(mine); return ct.attested })
	if ct, _ := h.chainTask(other); ct.attested {
		t.Fatal("checked for another Builder")
	}
}
