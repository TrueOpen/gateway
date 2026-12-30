package buildersync

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"errors"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"

	hubv1 "github.com/TrueOpen/nexus/gen/trueopen/hub/v1"
	nexusv1 "github.com/TrueOpen/nexus/gen/trueopen/nexus/v1"
	"github.com/TrueOpen/nexus/internal/chaincli"
)

const peerOperator = "builder-m"

// fakeDescriptors serves one Builder and its descriptors, counting the Builder reads.
type fakeDescriptors struct {
	builder     chaincli.BuilderState
	descriptors map[uint64]chaincli.ServiceDescriptorState
	reads       int
}

func (f *fakeDescriptors) QueryBuilder(_ context.Context, address string) (chaincli.BuilderState, error) {
	f.reads++
	if address != f.builder.Address {
		return chaincli.BuilderState{}, errors.New("not found")
	}
	return f.builder, nil
}

func (f *fakeDescriptors) QueryServiceDescriptor(_ context.Context, participantType, operator string, version uint64) (chaincli.ServiceDescriptorState, error) {
	d, ok := f.descriptors[version]
	if !ok || participantType != participantBuilder || operator != f.builder.Address {
		return chaincli.ServiceDescriptorState{}, errors.New("not found")
	}
	return d, nil
}

func grpcEndpoint(uri, pin string) chaincli.ServiceEndpoint {
	return chaincli.ServiceEndpoint{Kind: hubv1.ServiceEndpointKind_SERVICE_ENDPOINT_KIND_NEXUS_GRPC, URI: uri, TLSPubKeyHash: pin}
}

func descriptorsWith(endpoints ...chaincli.ServiceEndpoint) *fakeDescriptors {
	return &fakeDescriptors{
		builder: chaincli.BuilderState{Address: peerOperator, CurrentDescriptorVersion: 2},
		descriptors: map[uint64]chaincli.ServiceDescriptorState{
			1: {OperatorAddress: peerOperator, DescriptorVersion: 1, Endpoints: []chaincli.ServiceEndpoint{grpcEndpoint("http://old:9090", "")}},
			2: {OperatorAddress: peerOperator, DescriptorVersion: 2, Endpoints: endpoints},
		},
	}
}

// A member is reached at the NEXUS_GRPC endpoint of its current descriptor, and only there.
func TestPeerEndpointIsTheCurrentNexusGRPC(t *testing.T) {
	other := chaincli.ServiceEndpoint{Kind: hubv1.ServiceEndpointKind_SERVICE_ENDPOINT_KIND_UNSPECIFIED, URI: "http://other:1"}
	chain := descriptorsWith(other, grpcEndpoint("http://m:9090", ""))
	got, err := NewChainPeers(chain).endpoint(context.Background(), peerOperator)
	if err != nil || got.URI != "http://m:9090" {
		t.Fatalf("endpoint = %+v, %v", got, err)
	}

	for name, mutate := range map[string]func(*fakeDescriptors){
		"no NEXUS_GRPC endpoint": func(f *fakeDescriptors) {
			d := f.descriptors[2]
			d.Endpoints = []chaincli.ServiceEndpoint{other}
			f.descriptors[2] = d
		},
		"no current descriptor": func(f *fakeDescriptors) { f.builder.CurrentDescriptorVersion = 0 },
		"descriptor of another version": func(f *fakeDescriptors) {
			d := f.descriptors[2]
			d.DescriptorVersion = 1
			f.descriptors[2] = d
		},
		"descriptor of another operator": func(f *fakeDescriptors) {
			d := f.descriptors[2]
			d.OperatorAddress = "builder-x"
			f.descriptors[2] = d
		},
		"Builder read answers another address": func(f *fakeDescriptors) {
			f.builder.Address = "builder-x"
		},
	} {
		t.Run(name, func(t *testing.T) {
			chain := descriptorsWith(other, grpcEndpoint("http://m:9090", ""))
			mutate(chain)
			if got, err := NewChainPeers(chain).endpoint(context.Background(), peerOperator); err == nil {
				t.Fatalf("endpoint = %+v", got)
			}
		})
	}
}

// A resolved member client is used for endpointTTL, then the descriptor is read again.
func TestPeerClientIsResolvedAgainAfterTheTTL(t *testing.T) {
	chain := descriptorsWith(grpcEndpoint("http://m:9090", ""))
	now := time.UnixMilli(1_800_000_000_000)
	p := NewChainPeers(chain)
	p.now = func() time.Time { return now }
	for range 3 {
		if _, err := p.client(context.Background(), peerOperator); err != nil {
			t.Fatal(err)
		}
	}
	if chain.reads != 1 {
		t.Fatalf("descriptor read %d times within the TTL", chain.reads)
	}
	now = now.Add(endpointTTL)
	if _, err := p.client(context.Background(), peerOperator); err != nil || chain.reads != 2 {
		t.Fatalf("after the TTL: reads %d, %v", chain.reads, err)
	}
	if _, err := p.client(context.Background(), "builder-unknown"); !errors.Is(err, errNoPeer) {
		t.Fatalf("unknown member: %v", err)
	}
}

// Resolving a member again, after the TTL or after a failed call, leaves no connection of the
// earlier clients open.
func TestReplacedPeerClientsCloseTheirConnections(t *testing.T) {
	var mu sync.Mutex
	open, opened, fail := map[net.Conn]bool{}, 0, false
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		mu.Lock()
		defer mu.Unlock()
		if fail {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/proto")
	}))
	srv.EnableHTTP2 = true
	srv.Config.ConnState = func(c net.Conn, state http.ConnState) {
		mu.Lock()
		defer mu.Unlock()
		switch state {
		case http.StateNew:
			open[c] = true
			opened++
		case http.StateClosed, http.StateHijacked:
			delete(open, c)
		}
	}
	srv.StartTLS()
	defer srv.Close()

	pin := sha256.Sum256(srv.Certificate().RawSubjectPublicKeyInfo)
	now := time.UnixMilli(1_800_000_000_000)
	p := NewChainPeers(descriptorsWith(grpcEndpoint(srv.URL, hex.EncodeToString(pin[:]))))
	p.now = func() time.Time { return now }
	const rounds = 5
	for range rounds {
		if _, err := p.Sync(context.Background(), peerOperator, &nexusv1.SyncRequest{}); err != nil {
			t.Fatal(err)
		}
		now = now.Add(endpointTTL)
	}
	mu.Lock()
	fail = true
	mu.Unlock()
	for range rounds {
		if _, err := p.Sync(context.Background(), peerOperator, &nexusv1.SyncRequest{}); err == nil {
			t.Fatal("a failing member's sync succeeded")
		}
	}

	left := -1
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		mu.Lock()
		left = len(open)
		mu.Unlock()
		if left == 0 {
			break
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if opened != 2*rounds {
		t.Fatalf("%d connections were opened, want one per client: %d", opened, 2*rounds)
	}
	if left != 0 {
		t.Fatalf("%d of %d connections are still open", left, opened)
	}
}

// A call that runs while its client is replaced completes, and its connection ends afterwards.
func TestReplacedPeerClientFinishesItsCall(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	var requests, open atomic.Int32
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		if requests.Add(1) == 1 {
			close(started)
			<-release
		}
		w.Header().Set("Content-Type", "application/proto")
	}))
	srv.EnableHTTP2 = true
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		switch state {
		case http.StateNew:
			open.Add(1)
		case http.StateClosed:
			open.Add(-1)
		}
	}
	srv.StartTLS()
	defer srv.Close()
	releaseOnce := sync.OnceFunc(func() { close(release) })
	defer releaseOnce()

	pin := sha256.Sum256(srv.Certificate().RawSubjectPublicKeyInfo)
	p := NewChainPeers(descriptorsWith(grpcEndpoint(srv.URL, hex.EncodeToString(pin[:]))))
	var clock atomic.Int64
	clock.Store(1_800_000_000_000)
	p.now = func() time.Time { return time.UnixMilli(clock.Load()) }
	var transports []*http.Transport
	p.httpClient = func(e chaincli.ServiceEndpoint) (*http.Client, string, error) {
		c, base, err := peerHTTPClient(e)
		if err == nil {
			transport := c.Transport.(*http.Transport)
			transport.IdleConnTimeout = 200 * time.Millisecond
			transports = append(transports, transport)
		}
		return c, base, err
	}
	running := make(chan error, 1)
	go func() {
		_, err := p.Sync(context.Background(), peerOperator, &nexusv1.SyncRequest{})
		running <- err
	}()
	<-started
	clock.Add(endpointTTL.Milliseconds())
	if _, err := p.Sync(context.Background(), peerOperator, &nexusv1.SyncRequest{}); err != nil {
		t.Fatalf("sync with the new client: %v", err)
	}
	select {
	case err := <-running:
		t.Fatalf("the running sync ended with its client: %v", err)
	case <-time.After(500 * time.Millisecond):
	}
	releaseOnce()
	if err := <-running; err != nil {
		t.Fatalf("the sync that ran while its client was replaced: %v", err)
	}
	if len(transports) != 2 {
		t.Fatalf("%d clients were built, want 2", len(transports))
	}
	for deadline := time.Now().Add(5 * time.Second); open.Load() != 0; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("%d connections are still open", open.Load())
		}
	}
}

// Connections a replaced client could not close, because a call was still running, end on their own.
func TestPeerConnectionsHaveAnIdleTimeout(t *testing.T) {
	for _, uri := range []string{"http://m:9090", "https://m:443"} {
		client, _, err := peerHTTPClient(grpcEndpoint(uri, ""))
		if err != nil {
			t.Fatal(err)
		}
		if got := client.Transport.(*http.Transport).IdleConnTimeout; got != peerIdleTimeout {
			t.Fatalf("%s: idle timeout %v", uri, got)
		}
	}
}

func TestPeerHTTPClientSchemes(t *testing.T) {
	for _, tc := range []struct {
		uri, pin, base string
		ok             bool
	}{
		{"http://m:9090/", "", "http://m:9090", true},
		{"https://m:443/nexus/", "", "https://m:443/nexus", true},
		{"grpcs://m:443", "", "https://m:443", true},
		{"tcp://m:9090", "", "", false},
		{"m:9090", "", "", false},
		{"https://m:443", "zz", "", false},
		{"https://m:443", strings.Repeat("ab", 16), "", false},
	} {
		_, base, err := peerHTTPClient(grpcEndpoint(tc.uri, tc.pin))
		if (err == nil) != tc.ok || base != tc.base {
			t.Fatalf("%s pin %q: base %q, %v", tc.uri, tc.pin, base, err)
		}
	}
}

// A pinned endpoint takes only a certificate of the public key its descriptor names.
func TestPinnedPeerTakesOnlyTheNamedKey(t *testing.T) {
	named, other := selfSigned(t), selfSigned(t)
	pin := sha256.Sum256(named.RawSubjectPublicKeyInfo)
	client, _, err := peerHTTPClient(grpcEndpoint("https://m:443", hex.EncodeToString(pin[:])))
	if err != nil {
		t.Fatal(err)
	}
	verify := client.Transport.(*http.Transport).TLSClientConfig.VerifyConnection
	if err := verify(tls.ConnectionState{PeerCertificates: []*x509.Certificate{named}}); err != nil {
		t.Fatalf("named key refused: %v", err)
	}
	if err := verify(tls.ConnectionState{PeerCertificates: []*x509.Certificate{other}}); err == nil {
		t.Fatal("another key accepted")
	}
	if err := verify(tls.ConnectionState{}); err == nil {
		t.Fatal("no certificate accepted")
	}

	unpinned, _, err := peerHTTPClient(grpcEndpoint("https://m:443", ""))
	if err != nil {
		t.Fatal(err)
	}
	cfg := unpinned.Transport.(*http.Transport).TLSClientConfig
	if cfg.InsecureSkipVerify || cfg.VerifyConnection != nil {
		t.Fatal("an endpoint without a pin does not go by the system roots")
	}
}

func selfSigned(t *testing.T) *x509.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "m"}, NotBefore: time.Now(), NotAfter: time.Now().Add(time.Hour)}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return cert
}

// roundTripFunc answers HTTP requests in memory.
type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// A member that rate-limits the sync keeps its client; any other failure drops it, so the next
// call reads the member's descriptor again.
func TestRateLimitedPeerKeepsItsClient(t *testing.T) {
	status := http.StatusTooManyRequests
	chain := descriptorsWith(grpcEndpoint("http://m:9090", ""))
	p := NewChainPeers(chain)
	p.httpClient = func(e chaincli.ServiceEndpoint) (*http.Client, string, error) {
		_, base, err := peerHTTPClient(e)
		return &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			code := map[int]string{http.StatusTooManyRequests: "resource_exhausted", http.StatusServiceUnavailable: "unavailable"}[status]
			return &http.Response{StatusCode: status, Header: http.Header{"Content-Type": {"application/json"}}, Request: r,
				Body: io.NopCloser(strings.NewReader(`{"code":"` + code + `","message":"x"}`))}, nil
		})}, base, err
	}
	for range 2 {
		if _, err := p.Sync(context.Background(), peerOperator, &nexusv1.SyncRequest{}); connect.CodeOf(err) != connect.CodeResourceExhausted {
			t.Fatalf("rate-limited sync: %v", err)
		}
	}
	if chain.reads != 1 {
		t.Fatalf("a rate-limited member's descriptor was read %d times", chain.reads)
	}
	status = http.StatusServiceUnavailable
	for range 2 {
		if _, err := p.Sync(context.Background(), peerOperator, &nexusv1.SyncRequest{}); connect.CodeOf(err) != connect.CodeUnavailable {
			t.Fatalf("unavailable sync: %v", err)
		}
	}
	// The first failure dropped the cached client, so the second call read the descriptor again.
	if chain.reads != 2 {
		t.Fatalf("an unavailable member's descriptor was read %d times, want 2", chain.reads)
	}
}
