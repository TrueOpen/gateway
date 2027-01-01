package dispatchstream

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"testing"

	nexusv1 "github.com/TrueOpen/nexus/gen/trueopen/nexus/v1"
)

type kindError struct{ error }

func (kindError) ReasonCode() string { return "RESIGN_TOO_FAST" }

// A refusal is logged with the message's wire name and a fixed reason word, so a console that
// withholds error texts still tells the kinds apart. The frame is acknowledged as before.
func TestRefusalLogNamesTheMessageAndTheReason(t *testing.T) {
	cases := map[string]struct {
		sink   error
		frame  func(h *harness) *nexusv1.DispatchStreamFrameV1
		kind   string
		reason string
	}{
		"the receiver names a kind": {
			fmt.Errorf("receiver: %w", kindError{errors.New("too fast")}),
			func(h *harness) *nexusv1.DispatchStreamFrameV1 {
				return standingFrame(h.keys.standing(t, cortexA))
			},
			"task.v1.StandingHandraiseV1", "RESIGN_TOO_FAST",
		},
		"the receiver names none": {
			errors.New("ticket closed"),
			func(h *harness) *nexusv1.DispatchStreamFrameV1 {
				return acceptFrame(h.keys.accept(t, cortexA, "a"))
			},
			"task.v1.DispatchAcceptV1", "OTHER",
		},
		"the stream cannot verify it": {
			nil,
			func(h *harness) *nexusv1.DispatchStreamFrameV1 {
				m := h.keys.reject(t, cortexA, "r")
				m.ServiceSignature[0] ^= 1
				return rejectFrame(m)
			},
			"task.v1.DispatchRejectV1", "UNVERIFIED",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			var logs bytes.Buffer
			s := h.connect(cortexA, "1")
			h.hub.log = slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelWarn}))
			h.sinks.setErr(tc.sink)
			cursor := s.send(tc.frame(h))
			if got := s.stream.nextAck(t); got != cursor {
				t.Fatalf("acked %d, want %d", got, cursor)
			}
			var line map[string]any
			if err := json.Unmarshal(logs.Bytes(), &line); err != nil {
				t.Fatalf("want one log line, got %q: %v", logs.String(), err)
			}
			if line["msg"] != "cortex dispatch stream message refused" || line["operator"] != cortexA ||
				line["kind"] != tc.kind || line["reason_code"] != tc.reason {
				t.Fatalf("logged %v", line)
			}
		})
	}
}
