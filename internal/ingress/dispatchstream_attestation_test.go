package ingress

import (
	"context"
	"net/http"
	"testing"

	"github.com/TrueOpen/wire/dispatch"

	nexusv1 "github.com/TrueOpen/nexus/gen/trueopen/nexus/v1"
	"github.com/TrueOpen/nexus/internal/dispatchstream"
)

type headerBidi struct{ request, response http.Header }

func (b *headerBidi) Receive() (*nexusv1.DispatchStreamRequest, error) { return nil, context.Canceled }
func (b *headerBidi) Send(*nexusv1.DispatchStreamResponse) error       { return nil }
func (b *headerBidi) RequestHeader() http.Header                       { return b.request }
func (b *headerBidi) ResponseHeader() http.Header                      { return b.response }

type attestsServer struct{ attests bool }

func (s *attestsServer) Serve(_ context.Context, stream dispatchstream.FrameStream) error {
	declared, ok := stream.(dispatchstream.InputAttestationDeclarer)
	s.attests = ok && declared.AttestsInput()
	return nil
}

// The Builder declares input attestation on the response only when the request carried it, and only
// for the one value that declares it.
func TestDispatchStreamAnswersTheInputAttestationHeader(t *testing.T) {
	for value, want := range map[string]bool{"": false, "0": false, "true": false, "2": false, dispatch.InputAttestationCapabilityValue: true} {
		bidi := &headerBidi{request: http.Header{}, response: http.Header{}}
		if value != "" {
			bidi.request.Set(dispatch.InputAttestationCapabilityHeader, value)
		}
		server := &attestsServer{}
		if err := serveDispatchStream(context.Background(), server, bidi); err != nil {
			t.Fatal(err)
		}
		if got := bidi.response.Get(dispatch.InputAttestationCapabilityHeader) == dispatch.InputAttestationCapabilityValue; server.attests != want || got != want {
			t.Fatalf("header %q: attests %v, answered %v, want %v", value, server.attests, got, want)
		}
	}
}
