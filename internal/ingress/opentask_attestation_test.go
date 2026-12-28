package ingress

import (
	"context"
	"maps"
	"net/http"
	"testing"

	"github.com/TrueOpen/wire/dispatch"

	nexusv1 "github.com/TrueOpen/nexus/gen/trueopen/nexus/v1"
	"github.com/TrueOpen/nexus/gen/trueopen/nexus/v1/nexusv1connect"
	"github.com/TrueOpen/nexus/internal/opsmetrics"
	"github.com/TrueOpen/nexus/internal/types"
)

// The client declares that it decodes the input attestation fields with a header of OpenTask; any
// other value is no declaration. Each new order counts once.
func TestOpenTaskReadsTheClientsInputAttestationDeclaration(t *testing.T) {
	for value, want := range map[string]bool{dispatch.InputAttestationCapabilityValue: true, "": false, "0": false, "true": false} {
		t.Run("value "+value, func(t *testing.T) {
			var got []types.Order
			handler := &fakeHandler{}
			handler.onOrder = func(_ context.Context, o types.Order) error {
				got = append(got, o)
				return nil
			}
			metrics := opsmetrics.New()
			svc := newService(handler, AuthParams{Chain: testUserChain, ChainID: "trueopen-localnet", Bech32Prefix: "trueopen"},
				withTaskDataAPI(&fakeTaskDataAPI{chunkSize: 64}), withServiceMetrics(metrics))
			mux := http.NewServeMux()
			mux.Handle(nexusv1connect.NewIngressAPIHandler(svc))
			client := nexusv1connect.NewIngressAPIClient(&http.Client{Transport: handlerRoundTripper{h: mux}}, "http://task-data.test")
			stream := client.OpenTask(context.Background())
			if value != "" {
				stream.RequestHeader().Set(dispatch.InputAttestationCapabilityHeader, value)
			}
			header := openTaskHeader(t, mustSigner(t, testKeyHex), testSessionID("session-attest"+value), 5, []byte("input"))
			_ = stream.Send(&nexusv1.OpenTaskRequest{Frame: &nexusv1.OpenTaskRequest_Header{Header: header}})
			_ = stream.Send(&nexusv1.OpenTaskRequest{Frame: &nexusv1.OpenTaskRequest_Chunk{Chunk: []byte("input")}})
			if _, err := stream.CloseAndReceive(); err != nil {
				t.Fatal(err)
			}
			if len(got) != 1 || got[0].ReadsInputAttestation != want {
				t.Fatalf("orders %d, declared %t, want %t", len(got), len(got) == 1 && got[0].ReadsInputAttestation, want)
			}
			label := map[bool]string{true: "declared", false: "undeclared"}[want]
			if got := metrics.Snapshot().Counters[opsmetrics.CounterClientAttestation]; !maps.Equal(got, map[string]uint64{label: 1}) {
				t.Fatalf("client_attestation %v, want one %s", got, label)
			}
		})
	}
}
