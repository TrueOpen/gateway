package main

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha512"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"encoding/binary"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	hubv1 "github.com/TrueOpen/nexus/gen/trueopen/hub/v1"
	"github.com/TrueOpen/nexus/internal/chaincli"
	"github.com/TrueOpen/nexus/internal/config"
	"github.com/TrueOpen/nexus/internal/ingresstls"
	"github.com/TrueOpen/nexus/internal/servicekey"
	"github.com/TrueOpen/nexus/internal/signer"
	"github.com/TrueOpen/nexus/internal/tee"
	"github.com/TrueOpen/nexus/internal/types"
)

type fakeOnChainRegistry struct {
	builder       string
	endpoint      string
	tlsPinHex     string
	servicePub    string
	serviceAdr    string
	vrfPub        []byte
	pendingVRFPub []byte
	inactive      bool
}

func (f fakeOnChainRegistry) LatestHeight(_ context.Context) (uint64, error) {
	return 100, nil
}

func (f fakeOnChainRegistry) QueryBuilderSetAtHeight(_ context.Context, _ uint64) (chaincli.BuilderSet, error) {
	if f.inactive {
		return chaincli.BuilderSet{Epoch: 1, ActiveBuilderCount: 1, Members: []types.BuilderRef{{Address: "trueopen1otherbuilder", Rank: 1}}}, nil
	}
	return chaincli.BuilderSet{Epoch: 1, ActiveBuilderCount: 1, Members: []types.BuilderRef{{Address: f.builder, Endpoint: f.endpoint, Rank: 1}}}, nil
}

func (f fakeOnChainRegistry) QueryBuilder(_ context.Context, addr string) (chaincli.BuilderState, error) {
	return chaincli.BuilderState{Address: addr, CurrentDescriptorVersion: 1}, nil
}

func (f fakeOnChainRegistry) QueryServiceDescriptor(_ context.Context, participantType, addr string, version uint64) (chaincli.ServiceDescriptorState, error) {
	return chaincli.ServiceDescriptorState{
		ParticipantType:   participantType,
		OperatorAddress:   addr,
		DescriptorVersion: version,
		Endpoints: []chaincli.ServiceEndpoint{
			{
				Kind:            hubv1.ServiceEndpointKind_SERVICE_ENDPOINT_KIND_NEXUS_GRPC,
				URI:             f.endpoint,
				ProtocolVersion: "v1",
				TLSPubKeyHash:   f.tlsPinHex,
			},
		},
	}, nil
}

func (f fakeOnChainRegistry) QueryCurrentServiceKey(_ context.Context, participantType, addr string) (chaincli.ServiceKeyState, error) {
	return chaincli.ServiceKeyState{
		ParticipantType:    participantType,
		OperatorAddress:    addr,
		ServiceAddress:     f.serviceAdr,
		ServicePubKey:      f.servicePub,
		AuthorizationNonce: 1,
		Status:             servicekey.StatusActive,
	}, nil
}

func (f fakeOnChainRegistry) QueryVrfKey(_ context.Context, _, _ string) (chaincli.VrfKey, error) {
	return chaincli.VrfKey{ActivePubKey: f.vrfPub, ActiveFromEpoch: 1, PendingPubKey: f.pendingVRFPub, PendingFromEpoch: 2}, nil
}

type testLiveSNPProvider struct {
	vcekPriv    *ecdsa.PrivateKey
	vcekDER     []byte
	chipID      [64]byte
	measurement [48]byte
	tcb         uint64
}

func (p *testLiveSNPProvider) ProviderName() string { return "sev-guest-ioctl" }

func (p *testLiveSNPProvider) GetSNPQuote(_ context.Context, reportData [64]byte) (tee.RawSNPQuote, error) {
	var raw [tee.SNPReportSize]byte
	binary.LittleEndian.PutUint32(raw[0x00:0x04], 3)
	binary.LittleEndian.PutUint32(raw[0x04:0x08], 1)
	binary.LittleEndian.PutUint64(raw[0x08:0x10], uint64(1)<<tee.PolicyReserved1Bit) // DEBUG=0
	binary.LittleEndian.PutUint32(raw[0x30:0x34], 0)                                 // VMPL=0
	binary.LittleEndian.PutUint32(raw[0x34:0x38], tee.SignAlgoECDSAP384SHA384)
	binary.LittleEndian.PutUint64(raw[0x38:0x40], p.tcb)
	copy(raw[0x50:0x90], reportData[:])
	copy(raw[0x90:0xC0], p.measurement[:])
	binary.LittleEndian.PutUint64(raw[0x180:0x188], p.tcb)
	raw[0x188], raw[0x189], raw[0x18A] = 0x19, 0x01, 0x00
	copy(raw[0x1A0:0x1E0], p.chipID[:])

	digest := sha512.Sum384(raw[:tee.SNPSignedBodySize])
	rSig, sSig, err := ecdsa.Sign(rand.Reader, p.vcekPriv, digest[:])
	if err != nil {
		return tee.RawSNPQuote{}, err
	}
	if err := tee.EncodeECDSAP384SignatureToSNP(raw[:], rSig, sSig); err != nil {
		return tee.RawSNPQuote{}, err
	}
	return tee.RawSNPQuote{Report: raw, Provider: p.ProviderName()}, nil
}

func TestVerifierCLILiveHTTPSWithChainDiscoveryAndTamperDetection(t *testing.T) {
	tmpDir := t.TempDir()
	now := time.Now().UTC()

	// 1. Build synthetic AMD root chain + VCEK for offline test.
	arkPriv, _ := rsa.GenerateKey(rand.Reader, 2048)
	askPriv, _ := rsa.GenerateKey(rand.Reader, 2048)
	vcekPriv, _ := ecdsa.GenerateKey(elliptic.P384(), rand.Reader)

	arkTpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "ARK-Milan"},
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(24 * time.Hour),
		KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageCRLSign, BasicConstraintsValid: true, IsCA: true,
		SignatureAlgorithm: x509.SHA384WithRSAPSS,
	}
	arkDER, err := x509.CreateCertificate(rand.Reader, arkTpl, arkTpl, &arkPriv.PublicKey, arkPriv)
	if err != nil {
		t.Fatal(err)
	}
	arkCert, _ := x509.ParseCertificate(arkDER)

	askTpl := &x509.Certificate{
		SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "SEV-Milan"},
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(24 * time.Hour),
		KeyUsage: x509.KeyUsageCertSign, BasicConstraintsValid: true, IsCA: true,
		SignatureAlgorithm: x509.SHA384WithRSAPSS,
	}
	askDER, err := x509.CreateCertificate(rand.Reader, askTpl, arkCert, &askPriv.PublicKey, arkPriv)
	if err != nil {
		t.Fatal(err)
	}
	askCert, _ := x509.ParseCertificate(askDER)

	var chipID [64]byte
	chipID[0] = 0x77
	var meas [48]byte
	meas[0] = 0xee
	tcbParts := tee.TCBParts{BlSPL: 3, TeeSPL: 0, SnpSPL: 20, UcodeSPL: 200}
	tcbVal, _ := tee.ComposeTCB(tcbParts)
	mustInt := func(v uint8) []byte { b, _ := asn1.Marshal(int(v)); return b }
	prodASN1, _ := asn1.MarshalWithParams("Milan-B0", "ia5")
	vcekTpl := &x509.Certificate{
		SerialNumber: big.NewInt(3), Subject: pkix.Name{CommonName: "SEV-VCEK"},
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(24 * time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, SignatureAlgorithm: x509.SHA384WithRSAPSS,
		ExtraExtensions: []pkix.Extension{
			{Id: tee.OIDStructVersion, Value: mustInt(1)},
			{Id: tee.OIDProductName, Value: prodASN1},
			{Id: tee.OIDBlSPL, Value: mustInt(tcbParts.BlSPL)},
			{Id: tee.OIDTeeSPL, Value: mustInt(tcbParts.TeeSPL)},
			{Id: tee.OIDSnpSPL, Value: mustInt(tcbParts.SnpSPL)},
			{Id: tee.OIDUcodeSPL, Value: mustInt(tcbParts.UcodeSPL)},
			{Id: tee.OIDHWID, Value: chipID[:]},
		},
	}
	vcekDER, err := x509.CreateCertificate(rand.Reader, vcekTpl, askCert, &vcekPriv.PublicKey, askPriv)
	if err != nil {
		t.Fatal(err)
	}

	rootPEMFile := filepath.Join(tmpDir, "roots.pem")
	vcekFile := filepath.Join(tmpDir, "vcek.der")
	rootsPEM := append(
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: askDER}),
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: arkDER})...,
	)
	_ = os.WriteFile(rootPEMFile, rootsPEM, 0o600)
	_ = os.WriteFile(vcekFile, vcekDER, 0o600)

	// 2. Generate real Builder TLS material, secp256k1 operator & service keys, and Ed25519 VRF key.
	tlsMat, err := ingresstls.LoadOrCreate(config.IngressTLSConfig{Enabled: true}, tmpDir, []string{"127.0.0.1"})
	if err != nil {
		t.Fatal(err)
	}
	opSG, err := signer.NewFromBytes(bytes.Repeat([]byte{0x11}, 32), "trueopen")
	if err != nil {
		t.Fatal(err)
	}
	svcSG, err := signer.NewFromBytes(bytes.Repeat([]byte{0x22}, 32), "trueopen")
	if err != nil {
		t.Fatal(err)
	}
	vrfPub, _, _ := ed25519.GenerateKey(rand.Reader)

	fakeBin := filepath.Join(tmpDir, "nexus")
	_ = os.WriteFile(fakeBin, []byte("deterministic-nexus-binary"), 0o755)
	binHash, _ := tee.HashFileSHA256(fakeBin)

	cfg := config.Load()
	cfg.Security.Mode = config.SecurityProduction
	cfg.TEE.Enabled = true
	cfg.TEE.AutoGenerateKeys = true
	cfg.TEE.SealFile = filepath.Join(tmpDir, "sealed_keys.bin")
	cfg.TEE.VCEKCertFile = vcekFile
	cfg.TEE.CertChainFile = rootPEMFile
	cfg.TEE.CacheDir = filepath.Join(tmpDir, "cache")
	cfg.Chain.ChainID = "trueopen-testnet-1"
	cfg.Chain.GRPCAddr = "https://rpc.trueopen.example:9090"
	cfg.Ingress.TLS.Enabled = true
	cfg.Identity.PublicEndpoint = "https://127.0.0.1:8080"
	cfg.Identity.KeystoreFile = "/mnt/ramfs/op.ks"
	cfg.Identity.KeystorePasswordFile = "/mnt/ramfs/op.pw"

	prov := &testLiveSNPProvider{vcekPriv: vcekPriv, vcekDER: vcekDER, chipID: chipID, measurement: meas, tcb: tcbVal}
	teeSvc, err := tee.NewService(context.Background(), tee.ServiceDeps{
		Config:         cfg,
		Provider:       prov,
		BuilderAddress: opSG.Address(),
		TLSPubKeySPKI:  tlsMat.Leaf.RawSubjectPublicKeyInfo,
		ServicePubKey:  svcSG.PubKeyCompressed(),
		ServiceAddress: svcSG.Address(),
		VRFPubKey:      vrfPub,
		ExecutablePath: fakeBin,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Start TLS server presenting the Builder's self-signed TLS certificate.
	mux := http.NewServeMux()
	mux.Handle("GET "+tee.AttestationPath, teeSvc.Handler())
	httpsSrv := httptest.NewUnstartedServer(mux)
	httpsSrv.TLS = &tls.Config{Certificates: []tls.Certificate{tlsMat.Certificate}}
	httpsSrv.StartTLS()
	defer httpsSrv.Close()

	chain := fakeOnChainRegistry{
		builder:    opSG.Address(),
		endpoint:   httpsSrv.URL,
		tlsPinHex:  tlsMat.PubKeyHash,
		servicePub: strings.ToLower(hex.EncodeToString(svcSG.PubKeyCompressed())),
		serviceAdr: svcSG.Address(),
		vrfPub:     vrfPub,
	}

	// 3. Third-party verification using ONLY on-chain registry + reproducible build hashes MUST pass.
	res, err := executeVerify(context.Background(), verifyOptions{
		ChainID:          "trueopen-testnet-1",
		BuilderAddress:   opSG.Address(),
		MeasurementHex:   hex.EncodeToString(meas[:]),
		BinarySHA256Hex:  hex.EncodeToString(binHash[:]),
		RootCertChainPEM: rootPEMFile,
		AllowPrivateIP:   true,
		Timeout:          10 * time.Second,
	}, chain)
	if err != nil {
		t.Fatalf("live pinned HTTPS + on-chain discovery verification failed: %v", err)
	}
	if res.NonceHex == "" || len(res.NonceHex) != 64 {
		t.Fatalf("expected fresh 32-byte challenge nonce to be verified, got %q", res.NonceHex)
	}
	if !res.OnChainActiveBuilder || res.MatchedVRFSlot != "active" {
		t.Fatalf("expected OnChainActiveBuilder=true and MatchedVRFSlot=active, got %+v", res)
	}

	// 4. Changing 1 byte of expected binary hash or rotating TLS pin on chain without TEE MUST fail.
	badBin := binHash
	badBin[31] ^= 0xff
	if _, err := executeVerify(context.Background(), verifyOptions{
		ChainID:          "trueopen-testnet-1",
		BuilderAddress:   opSG.Address(),
		MeasurementHex:   hex.EncodeToString(meas[:]),
		BinarySHA256Hex:  hex.EncodeToString(badBin[:]),
		RootCertChainPEM: rootPEMFile,
		AllowPrivateIP:   true,
		Timeout:          10 * time.Second,
	}, chain); err == nil {
		t.Fatal("verification unexpectedly succeeded with 1-byte altered binary hash")
	}

	tamperedChain := chain
	tamperedChain.tlsPinHex = strings.Repeat("00", 31) + "ff"
	if _, err := executeVerify(context.Background(), verifyOptions{
		ChainID:          "trueopen-testnet-1",
		BuilderAddress:   opSG.Address(),
		BinarySHA256Hex:  hex.EncodeToString(binHash[:]),
		RootCertChainPEM: rootPEMFile,
		AllowPrivateIP:   true,
		Timeout:          10 * time.Second,
	}, tamperedChain); err == nil || !strings.Contains(err.Error(), "TLS SPKI pin mismatch") {
		t.Fatalf("expected TLS SPKI pin mismatch on HTTPS handshake, got %v", err)
	}

	// 5. What says nothing about the gateway leaves it undecided: a chain node that does not answer, a
	// revocation list that cannot be used or had, Google's server. A gateway that is wrong stays wrong.
	crl := func(name string, next time.Time, revoked ...x509.RevocationListEntry) string {
		der, err := x509.CreateRevocationList(rand.Reader, &x509.RevocationList{Number: big.NewInt(1), ThisUpdate: now.Add(-time.Hour), NextUpdate: next,
			SignatureAlgorithm: x509.SHA384WithRSAPSS, RevokedCertificateEntries: revoked}, arkCert, arkPriv)
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(tmpDir, name)
		if err := os.WriteFile(path, der, 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	good := crl("good.crl", now.Add(time.Hour))
	expired := crl("expired.crl", now.Add(-time.Minute))
	revoked := crl("revoked.crl", now.Add(time.Hour), x509.RevocationListEntry{SerialNumber: vcekTpl.SerialNumber, RevocationTime: now.Add(-time.Hour)})
	garbage := filepath.Join(tmpDir, "garbage.crl")
	_ = os.WriteFile(garbage, []byte("<html>busy</html>"), 0o600)
	answers := map[string]int{}
	transport := http.DefaultClient.Transport
	http.DefaultClient.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: answers[r.URL.Host], Body: io.NopCloser(strings.NewReader("busy")), Request: r}, nil
	})
	defer func() { http.DefaultClient.Transport = transport }()
	const amd, google = "kdsintf.amd.com", "storage.googleapis.com"
	for _, tc := range []struct {
		name, crl, endorsement string
		binary                 [32]byte
		answer                 int
		chainErr               string
		pass, undecided        bool
	}{
		{name: "usable list", crl: good, binary: binHash, pass: true},
		{name: "certificate revoked", crl: revoked, binary: binHash},
		{name: "expired list", crl: expired, binary: binHash, undecided: true},
		{name: "damaged list", crl: garbage, binary: binHash, undecided: true},
		{name: "damaged list, wrong gateway", crl: garbage, binary: badBin},
		{name: "AMD answers 403", crl: "auto", answer: 403, binary: binHash, undecided: true},
		{name: "AMD answers 404", crl: "auto", answer: 404, binary: binHash, undecided: true},
		{name: "AMD answers 403, wrong gateway", crl: "auto", answer: 403, binary: badBin},
		{name: "Google answers 403", endorsement: "auto", answer: 403, binary: binHash, undecided: true},
		{name: "Google has no such firmware", endorsement: "auto", answer: 404, binary: binHash},
		{name: "chain height", chainErr: "LatestHeight", binary: binHash, undecided: true},
		{name: "chain set", chainErr: "QueryBuilderSetAtHeight", binary: binHash, undecided: true},
		{name: "chain gateway", chainErr: "QueryBuilder", binary: binHash, undecided: true},
		{name: "chain descriptor", chainErr: "QueryServiceDescriptor", binary: binHash, undecided: true},
		{name: "chain service key", chainErr: "QueryCurrentServiceKey", binary: binHash, undecided: true},
		{name: "chain VRF key", chainErr: "QueryVrfKey", binary: binHash, undecided: true},
	} {
		answers[amd], answers[google] = tc.answer, tc.answer
		_, err := executeVerify(context.Background(), verifyOptions{
			ChainID: "trueopen-testnet-1", BuilderAddress: opSG.Address(), MeasurementHex: hex.EncodeToString(meas[:]), ProductLine: "Milan",
			BinarySHA256Hex: hex.EncodeToString(tc.binary[:]), RootCertChainPEM: rootPEMFile, AllowPrivateIP: true, Timeout: 10 * time.Second,
			CRLFile: tc.crl, FirmwareEndorsement: tc.endorsement, StaticQuote: true, // the gateway limits how often it answers a nonce
		}, failingChain{chain, tc.chainErr})
		if (err == nil) != tc.pass || errors.Is(err, errUndecided) != tc.undecided {
			t.Errorf("%s: pass %v, undecided %v: %v", tc.name, err == nil, errors.Is(err, errUndecided), err)
		}
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// failingChain is a chain node that does not answer one of the queries.
type failingChain struct {
	fakeOnChainRegistry
	fails string
}

func (c failingChain) fail(query string) error {
	if c.fails == query {
		return errors.New("rpc error: code = Unavailable")
	}
	return nil
}

func (c failingChain) LatestHeight(ctx context.Context) (uint64, error) {
	return 100, c.fail("LatestHeight")
}

func (c failingChain) QueryBuilderSetAtHeight(ctx context.Context, h uint64) (chaincli.BuilderSet, error) {
	set, _ := c.fakeOnChainRegistry.QueryBuilderSetAtHeight(ctx, h)
	return set, c.fail("QueryBuilderSetAtHeight")
}

func (c failingChain) QueryBuilder(ctx context.Context, addr string) (chaincli.BuilderState, error) {
	b, _ := c.fakeOnChainRegistry.QueryBuilder(ctx, addr)
	return b, c.fail("QueryBuilder")
}

func (c failingChain) QueryServiceDescriptor(ctx context.Context, kind, addr string, v uint64) (chaincli.ServiceDescriptorState, error) {
	d, _ := c.fakeOnChainRegistry.QueryServiceDescriptor(ctx, kind, addr, v)
	return d, c.fail("QueryServiceDescriptor")
}

func (c failingChain) QueryCurrentServiceKey(ctx context.Context, kind, addr string) (chaincli.ServiceKeyState, error) {
	k, _ := c.fakeOnChainRegistry.QueryCurrentServiceKey(ctx, kind, addr)
	return k, c.fail("QueryCurrentServiceKey")
}

func (c failingChain) QueryVrfKey(ctx context.Context, kind, addr string) (chaincli.VrfKey, error) {
	k, _ := c.fakeOnChainRegistry.QueryVrfKey(ctx, kind, addr)
	return k, c.fail("QueryVrfKey")
}
