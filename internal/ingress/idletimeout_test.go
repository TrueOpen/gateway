package ingress

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"testing"
	"time"

	"golang.org/x/net/http2"

	nexusv1 "github.com/TrueOpen/nexus/gen/trueopen/nexus/v1"
	"github.com/TrueOpen/nexus/gen/trueopen/nexus/v1/nexusv1connect"
	"github.com/TrueOpen/nexus/internal/config"
	"github.com/TrueOpen/nexus/internal/ingresstls"
	"github.com/TrueOpen/nexus/internal/taskdata"
)

const testIdleTimeout = 300 * time.Millisecond

// idleServer starts a Server with testIdleTimeout, over TLS or plaintext, and returns it with an
// HTTP/2 client of its own connections and its base URL.
func idleServer(t *testing.T, secure bool, opts ...Option) (*Server, *http.Client, string) {
	t.Helper()
	if secure {
		material, err := ingresstls.LoadOrCreate(config.IngressTLSConfig{Enabled: true}, t.TempDir(), []string{"127.0.0.1"})
		if err != nil {
			t.Fatal(err)
		}
		opts = append(opts, WithTLS(material.Certificate))
	}
	s, err := New(slog.New(slog.NewTextHandler(io.Discard, nil)), config.IngressConfig{ListenAddr: "127.0.0.1:0"},
		AuthParams{Chain: testUserChain}, &fakeHandler{}, opts...)
	if err != nil {
		t.Fatal(err)
	}
	if s.idleTimeout != defaultIdleTimeout {
		t.Fatalf("idle timeout %v, want %v", s.idleTimeout, defaultIdleTimeout)
	}
	s.idleTimeout = testIdleTimeout
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	transport, base := &http2.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}}, "https://"+s.Addr()
	if !secure {
		base = "http://" + s.Addr()
		transport = &http2.Transport{AllowHTTP: true, DialTLSContext: func(ctx context.Context, network, addr string, _ *tls.Config) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, network, addr)
		}}
	}
	t.Cleanup(func() {
		transport.CloseIdleConnections()
		_ = s.Stop(context.Background())
	})
	return s, &http.Client{Transport: transport}, base
}

func waitNoConnections(t *testing.T, s *Server) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); s.OpenConnections() != 0; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("%d idle connections are still open", s.OpenConnections())
		}
	}
}

func overBothTransports(t *testing.T, run func(t *testing.T, secure bool)) {
	t.Run("TLS", func(t *testing.T) { run(t, true) })
	t.Run("plaintext", func(t *testing.T) { run(t, false) })
}

func TestIdleConnectionsAreClosed(t *testing.T) {
	overBothTransports(t, func(t *testing.T, secure bool) {
		s, client, base := idleServer(t, secure)
		resp, err := client.Get(base + "/healthz")
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		if resp.ProtoMajor != 2 || s.OpenConnections() != 1 {
			t.Fatalf("%s, %d connections", resp.Proto, s.OpenConnections())
		}
		waitNoConnections(t, s)
	})
}

// A dispatch stream without traffic outlives the idle timeout; its connection ends after it does.
func TestQuietDispatchStreamOutlivesTheIdleTimeout(t *testing.T) {
	overBothTransports(t, func(t *testing.T, secure bool) {
		s, client, base := idleServer(t, secure, WithDispatchStream(echoServer{}))
		stream := nexusv1connect.NewIngressAPIClient(client, base).DispatchStream(context.Background())
		for i := range uint64(3) {
			if i > 0 {
				time.Sleep(4 * testIdleTimeout)
			}
			if err := stream.Send(&nexusv1.DispatchStreamRequest{Frame: &nexusv1.DispatchStreamFrameV1{Cursor: i + 1}}); err != nil {
				t.Fatalf("send %d: %v", i, err)
			}
			if resp, err := stream.Receive(); err != nil || resp.GetFrame().GetCursor() != i+1 {
				t.Fatalf("receive %d: %v, %v", i, resp, err)
			}
		}
		if err := stream.CloseRequest(); err != nil {
			t.Fatal(err)
		}
		if _, err := stream.Receive(); !errors.Is(err, io.EOF) {
			t.Fatalf("end of the stream: %v", err)
		}
		_ = stream.CloseResponse()
		waitNoConnections(t, s)
	})
}

// An upload that pauses for longer than the idle timeout still arrives whole.
func TestPausedUploadOutlivesTheIdleTimeout(t *testing.T) {
	overBothTransports(t, func(t *testing.T, secure bool) {
		api := &fakeTaskDataAPI{metadata: taskdata.Metadata{
			Key: testObjectKey(taskdata.ObjectKindEvidenceManifest), SemanticHash: testPBContent, SizeBytes: 4,
			MediaType: "application/octet-stream", State: taskdata.StateReady, RetentionStatus: taskdata.RetentionActive,
		}}
		_, client, base := idleServer(t, secure, func(s *Server) { s.taskData = api })
		stream := nexusv1connect.NewIngressAPIClient(client, base).UploadTaskResultObject(context.Background())
		frames := []*nexusv1.UploadTaskResultObjectRequest{
			{Frame: &nexusv1.UploadTaskResultObjectRequest_Header{Header: &nexusv1.UploadTaskResultObjectHeaderV1{
				ObjectRef: testRefPB(nexusv1.TaskDataObjectKind_TASK_DATA_OBJECT_KIND_EVIDENCE_MANIFEST),
				SizeBytes: 4, MediaType: api.metadata.MediaType, RequestAuth: testAuthPB("UploadTaskResultObject", 7),
			}}},
			{Frame: &nexusv1.UploadTaskResultObjectRequest_Chunk{Chunk: []byte("ab")}},
			{Frame: &nexusv1.UploadTaskResultObjectRequest_Chunk{Chunk: []byte("cd")}},
		}
		for i, frame := range frames {
			if i > 0 {
				time.Sleep(4 * testIdleTimeout)
			}
			if err := stream.Send(frame); err != nil {
				t.Fatalf("send %d: %v", i, err)
			}
		}
		resp, err := stream.CloseAndReceive()
		if err != nil || !resp.Msg.GetAccepted() || !bytes.Equal(bytes.Join(api.upload.chunks, nil), []byte("abcd")) {
			t.Fatalf("upload: %v, %v", resp, err)
		}
	})
}
