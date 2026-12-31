package main

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

const goodAddress = "trueopen1sspzmuggm5j5afemjd8eexym30wt7vhknxnxdm"

const goodStorage = `{"endpoint":"https://s3.example.org:8443","region":"eu-central-1","bucket":"audit-1",
 "admin":{"access_key":"a1","secret_key":"s/1+="},"uploader":{"access_key":"a2","secret_key":"s2"},"downloader":{"access_key":"a3","secret_key":"s3"}}`

func goodInputs(t *testing.T) operatorInputs {
	t.Helper()
	storage, err := parseAuditStorage(goodStorage)
	if err != nil {
		t.Fatal(err)
	}
	return operatorInputs{BuilderAddress: goodAddress, PublicEndpoint: "https://10.0.0.1:8080", AuditStorage: storage}
}

func TestOperatorInputsCannotInjectConfiguration(t *testing.T) {
	const tmpl = "@BUILDER_ADDRESS@ @PUBLIC_ENDPOINT@ @AUDIT_ENDPOINT@ @AUDIT_REGION@ @AUDIT_BUCKET@"
	out, err := renderConfig(tmpl, goodInputs(t))
	if want := goodAddress + " https://10.0.0.1:8080 https://s3.example.org:8443 eu-central-1 audit-1"; err != nil || out != want {
		t.Fatalf("%q, %v", out, err)
	}
	refused := func(name string, change func(*operatorInputs)) {
		in := goodInputs(t)
		change(&in)
		if out, err := renderConfig(tmpl, in); err == nil {
			t.Errorf("%s: accepted: %q", name, out)
		}
	}
	for _, v := range []string{"", goodAddress + "\nchain: x"} {
		refused("address "+v, func(in *operatorInputs) { in.BuilderAddress = v })
	}
	for _, v := range []string{
		"http://a.example:1", "https://a.example", "https://a.example:0", "https://a\"b:1", "https://a.example:1/x",
		"https://a.example:1\"\ntee: {}", "https://[fe80::1%25eth0\"]:1", "https://u@a.example:1",
	} {
		refused("public endpoint "+v, func(in *operatorInputs) { in.PublicEndpoint = v })
	}
	for _, v := range []string{
		"", "http://s3.example.org", "https://", "https://10.0.0.1", "https://127.0.0.1:26657", "https://s3.example.org:0",
		"https://s3.example.org/x", "https://u@s3.example.org", "https://s3.example.org?x", "https://s3.example.org\"\nv1: {}",
	} {
		refused("storage endpoint "+v, func(in *operatorInputs) { in.AuditStorage.Endpoint = v })
	}
	for _, v := range []string{"", "a\"b", "a b", "a\nb"} {
		refused("region "+v, func(in *operatorInputs) { in.AuditStorage.Region = v })
		refused("bucket "+v, func(in *operatorInputs) { in.AuditStorage.Bucket = v })
		refused("key "+v, func(in *operatorInputs) { in.AuditStorage.Uploader.SecretKey = v })
	}
}

// The credentials reach nexus under fixed names, and no error repeats them: errors go to the console.
func TestAuditStorageCredentials(t *testing.T) {
	env := goodInputs(t).AuditStorage.environment()
	want := []string{"AUDIT_S3_ADMIN_ACCESS_KEY=a1", "AUDIT_S3_ADMIN_SECRET_KEY=s/1+=", "AUDIT_S3_UPLOADER_ACCESS_KEY=a2",
		"AUDIT_S3_UPLOADER_SECRET_KEY=s2", "AUDIT_S3_DOWNLOADER_ACCESS_KEY=a3", "AUDIT_S3_DOWNLOADER_SECRET_KEY=s3"}
	if !slices.Equal(env, want) {
		t.Fatalf("%q", env)
	}
	for _, raw := range []string{
		"hunter2", `{"admin":"hunter2"}`, `{"hunter2":1}`, goodStorage + `{"x":"hunter2"}`,
		strings.Replace(goodStorage, "s2", "hunter2 ", 1), strings.Replace(goodStorage, `"region"`, `"env":"hunter2","region"`, 1),
	} {
		s, err := parseAuditStorage(raw)
		if err == nil {
			err = s.validate()
		}
		if err == nil || strings.Contains(err.Error(), "hunter2") {
			t.Errorf("%s: %v", raw, err)
		}
	}
}

// Every network directory must load and take the operator inputs.
func TestNetworkDirectories(t *testing.T) {
	dirs, err := filepath.Glob("../networks/*")
	if err != nil || len(dirs) == 0 {
		t.Fatalf("%v, %v", dirs, err)
	}
	for _, dir := range dirs {
		raw, err := os.ReadFile(filepath.Join(dir, "network.json"))
		if err != nil {
			t.Fatal(err)
		}
		cfg, err := loadNetwork(raw)
		if err != nil {
			t.Fatalf("%s: %v", dir, err)
		}
		tmpl, err := os.ReadFile(filepath.Join(dir, "nexus.yaml.tmpl"))
		if err != nil {
			t.Fatal(err)
		}
		out, err := renderConfig(string(tmpl), goodInputs(t))
		if err != nil {
			t.Fatalf("%s: %v", dir, err)
		}
		// Chain addresses in the configuration are tunnel ends, and every tunnel is used.
		for i := range cfg.Tunnels {
			if listen := cfg.Tunnels[i].Listen; strings.Count(out, listen+"\n") != 1 {
				t.Errorf("%s: tunnel %s is not in nexus.yaml.tmpl exactly once", dir, listen)
			}
		}
	}
}

func TestLogFilterWithholdsFreeText(t *testing.T) {
	const secret = "tell me about my illness"
	var out strings.Builder
	f := newLogFilter(func(line string, _ class) { out.WriteString(line + "\n") })
	defer served.Store(false)
	served.Store(false)
	fmt.Fprint(f, `{"level":"WARN","msg":"startup chain read failed; retrying","err":"dial refused: no route"}`+"\nerror: ingress: port in use\n")
	for _, want := range []string{"dial refused: no route", "error: ingress: port in use"} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("start failure hidden: missing %q in %s", want, out.String())
		}
	}
	fmt.Fprint(f, `{"level":"INFO","msg":"ingress listening with TLS (connect: grpc + grpc-web + http/json)","addr":":8080"}`+"\n")
	fmt.Fprintf(f, "error: %s\n", secret)
	fmt.Fprintf(f, `{"time":"2026-12-26T00:00:00Z","level":"ERROR","msg":"dispatch failed","task_id":"abc","n":3,"err":%q,"nested":{"x":%q}}`+"\n", secret, secret)
	fmt.Fprintf(f, `{"level":"INFO","msg":"m","status":%q}`+"\n", secret+"?!")
	fmt.Fprintf(f, "panic: %s\n\ngoroutine 1 [running]:\nmain.f(0x1)\n\t/src/nexus/main.go:12 +0x1\n%s\n", secret, secret)
	_, _ = f.Write(bytes.Repeat([]byte("x"), maxLogLine+1))
	fmt.Fprintf(f, `{"level":"INFO","msg":"m","session_id":%q}`+"\n", secret)
	got := out.String()
	if strings.Contains(got, "illness") {
		t.Fatalf("user text reached the console: %s", got)
	}
	for _, want := range []string{"dispatch failed", `"task_id":"abc"`, `"n":3`, "/src/nexus/main.go:12", "panic [text withheld]", "overlong line dropped"} {
		if !strings.Contains(got, want) {
			t.Errorf("missing %q in %s", want, got)
		}
	}
}

func TestStateRoundTripAndDamage(t *testing.T) {
	if _, err := decodeState(bytes.NewReader(make([]byte, 4096))); !errors.Is(err, errNoState) {
		t.Fatalf("empty partition: %v", err)
	}
	raw, err := encodeState([]byte("sealed"))
	if err != nil {
		t.Fatal(err)
	}
	if got, err := decodeState(bytes.NewReader(append(raw, 0, 0))); err != nil || string(got) != "sealed" {
		t.Fatalf("%q, %v", got, err)
	}
	for i := range raw {
		bad := bytes.Clone(raw)
		bad[i] ^= 1
		if _, err := decodeState(bytes.NewReader(bad)); err == nil || errors.Is(err, errNoState) {
			t.Fatalf("damage at byte %d gave %v", i, err)
		}
	}
	dev := t.TempDir() + "/part"
	if err := os.WriteFile(dev, make([]byte, 8192), 0o600); err != nil {
		t.Fatal(err)
	}
	src := t.TempDir() + "/seal"
	if err := os.WriteFile(src, []byte("sealed"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := saveSeal(src, dev); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(dev)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if got, err := decodeState(f); err != nil || string(got) != "sealed" {
		t.Fatalf("%q, %v", got, err)
	}
}

// tlsEcho answers every connection with its name.
func tlsEcho(t *testing.T, name string) remote {
	t.Helper()
	return tlsEchoAt(t, name, "127.0.0.1:0")
}

func tlsEchoAt(t *testing.T, name, addr string) remote {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tpl := &x509.Certificate{SerialNumber: big.NewInt(1), NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour)}
	der, err := x509.CreateCertificate(rand.Reader, tpl, tpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	l, err := tls.Listen("tcp", addr, &tls.Config{NextProtos: []string{"h2"}, Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go func() { _, _ = io.WriteString(c, name); c.Close() }()
		}
	}()
	pin := sha256.Sum256(cert.RawSubjectPublicKeyInfo)
	return remote{Addr: l.Addr().String(), SPKISHA256: hex.EncodeToString(pin[:])}
}

func TestTunnelOnlyReachesPinnedNodes(t *testing.T) {
	genuine, fake := tlsEcho(t, "genuine"), tlsEcho(t, "fake")
	fake.SPKISHA256 = genuine.SPKISHA256
	read := func(node remote) string {
		tun := &tunnel{ALPN: []string{"h2"}, remote: node}
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer l.Close()
		go tun.serve(l)
		c, err := net.Dial("tcp", l.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		_ = c.SetDeadline(time.Now().Add(10 * time.Second))
		got, _ := io.ReadAll(c)
		return string(got)
	}
	if got := read(genuine); got != "genuine" {
		t.Fatalf("pinned node: %q", got)
	}
	if got := read(fake); got != "" {
		t.Fatalf("node with another key was accepted: %q", got)
	}
}

// The name service is one thing all nodes depend on. When it fails or gives a wrong address, the
// tunnel uses the IP where it last saw the pinned key, and still accepts no other key there.
func TestTunnelRemembersWhereTheNodeWas(t *testing.T) {
	dial := func(r remote) (string, time.Duration) {
		start := time.Now()
		c, err := dialNode(r, []string{"h2"})
		took := time.Since(start)
		if err != nil {
			return "", took
		}
		defer c.Close()
		_ = c.SetDeadline(time.Now().Add(10 * time.Second))
		got, _ := io.ReadAll(c)
		return string(got), took
	}
	// localhost resolves to 127.0.0.1; 127.0.0.2 with the same port plays the place where the node was.
	at := func(host string, r remote) remote {
		_, port, _ := net.SplitHostPort(r.Addr)
		return remote{Addr: net.JoinHostPort(host, port), SPKISHA256: r.SPKISHA256}
	}
	old := func(r remote) string { _, port, _ := net.SplitHostPort(r.Addr); return "127.0.0.2:" + port }

	node := tlsEcho(t, "genuine")
	named := at("localhost", node)
	if got, _ := dial(named); got != "genuine" {
		t.Fatalf("by name: %q", got)
	}
	if ip, _ := provenIPs.Load(named.nodeKey()); ip != "127.0.0.1" {
		t.Fatalf("remembered %v", ip)
	}

	gone := at("node.invalid", node)
	if got, _ := dial(gone); got != "" {
		t.Fatalf("unknown name without a proven IP: %q", got)
	}
	provenIPs.Store(gone.nodeKey(), "127.0.0.1")
	if got, _ := dial(gone); got != "genuine" {
		t.Fatalf("name does not resolve: %q", got)
	}

	fake := tlsEcho(t, "fake")
	fake = at("node.invalid", remote{Addr: fake.Addr, SPKISHA256: node.SPKISHA256})
	if got, _ := dial(fake); got != "" {
		t.Fatalf("another key at the proven IP was accepted: %q", got)
	}

	// The name leads to a machine with another key.
	wrong := tlsEcho(t, "wrong")
	was := tlsEchoAt(t, "was here", old(wrong))
	moved := at("localhost", remote{Addr: wrong.Addr, SPKISHA256: was.SPKISHA256})
	provenIPs.Store(moved.nodeKey(), "127.0.0.2")
	if got, _ := dial(moved); got != "was here" {
		t.Fatalf("name leads to another key: %q", got)
	}

	// The name leads to a machine that takes the connection and says nothing.
	silent, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer silent.Close()
	was = tlsEchoAt(t, "was here", old(remote{Addr: silent.Addr().String()}))
	moved = at("localhost", remote{Addr: silent.Addr().String(), SPKISHA256: was.SPKISHA256})
	provenIPs.Store(moved.nodeKey(), "127.0.0.2")
	if got, took := dial(moved); got != "was here" || took > 1400*time.Millisecond {
		t.Fatalf("name leads to a silent machine: %q after %s", got, took)
	}

	// The node has moved and the machine it left is off: the name wins, and the new IP is remembered.
	moved = at("localhost", node)
	provenIPs.Store(moved.nodeKey(), "127.0.0.2")
	if got, _ := dial(moved); got != "genuine" {
		t.Fatalf("after a move: %q", got)
	}
	if ip, _ := provenIPs.Load(moved.nodeKey()); ip != "127.0.0.1" {
		t.Fatalf("after a move remembered %v", ip)
	}
}

// The node closes a keep-alive connection that has been idle for 10 seconds. nexus must see that at
// once: a connection that looks open and leads nowhere swallows the next request sent on it.
func TestTunnelPassesOnTheNodesClose(t *testing.T) {
	node := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "ok") }))
	node.Config.IdleTimeout = 200 * time.Millisecond
	node.StartTLS()
	defer node.Close()
	pin := sha256.Sum256(node.Certificate().RawSubjectPublicKeyInfo)
	tun := &tunnel{ALPN: []string{"http/1.1"}, remote: remote{Addr: node.Listener.Addr().String(), SPKISHA256: hex.EncodeToString(pin[:])}}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	go tun.serve(l)
	client := &http.Client{Transport: &http.Transport{}, Timeout: 1500 * time.Millisecond}
	defer client.CloseIdleConnections()
	for i := range 3 {
		if i > 0 {
			time.Sleep(600 * time.Millisecond)
		}
		start := time.Now()
		resp, err := client.Get("http://" + l.Addr().String())
		if err != nil {
			t.Fatalf("request %d after %s: %v", i, time.Since(start), err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
	}
}

func TestNetworkConfigIsStrict(t *testing.T) {
	pin := strings.Repeat("ab", 32)
	good := `{"nodes":{"a":{"host":"n","spki_sha256":"` + pin + `"}},` +
		`"tunnels":[{"listen":"127.0.0.1:9090","alpn":["h2"],"node":"a","port":9443}]}`
	cfg, err := loadNetwork([]byte(good))
	if err != nil {
		t.Fatal(err)
	}
	if got := cfg.Tunnels[0].remote; got != (remote{Addr: "n:9443", SPKISHA256: pin}) {
		t.Fatalf("the tunnel leads to %+v", got)
	}
	for _, bad := range []string{
		`{}`, strings.Replace(good, "127.0.0.1", "0.0.0.0", 1), strings.Replace(good, pin, "", 1),
		strings.Replace(good, `"host":"n"`, `"host":"n:9443"`, 1), strings.Replace(good, `"host":"n"`, `"host":""`, 1),
		strings.Replace(good, `"node":"a"`, `"node":"b"`, 1), strings.Replace(good, `,"port":9443`, "", 1),
		strings.Replace(good, `{"a":`, `{"unused":{"host":"m","spki_sha256":"`+pin+`"},"a":`, 1),
		strings.Replace(good, `"alpn"`, `"insecure":true,"alpn"`, 1),
	} {
		if _, err := loadNetwork([]byte(bad)); err == nil {
			t.Errorf("accepted %s", bad)
		}
	}
}

// A stalled serial port must not hold up nexus, and must cost ordinary lines before errors.
func TestConsoleNeverBlocksTheWriter(t *testing.T) {
	c := newConsole(4<<10, 1<<10)
	r, w := io.Pipe() // nobody reads yet: the first write hangs like a full serial port
	go c.run(w)
	line := strings.Repeat("x", 99)
	done := make(chan struct{})
	go func() {
		for range 1000 {
			c.put(line, ordinary)
		}
		c.put("ERROR kept", urgent)
		for i := range 100 {
			c.put(fmt.Sprintf("key %d %s", i, line), key)
		}
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("put blocked on a stalled console")
	}
	var got bytes.Buffer
	copied := make(chan struct{})
	go func() { _, _ = io.Copy(&got, r); close(copied) }()
	c.drain(5 * time.Second)
	_ = w.Close()
	<-copied
	s := got.String()
	if !strings.Contains(s, "ERROR kept") || !strings.Contains(s, "log lines dropped") || c.droppedLines() < 900 {
		t.Fatalf("console wrote %q", s)
	}
	for i := range 100 {
		if !strings.Contains(s, fmt.Sprintf("key %d ", i)) {
			t.Fatalf("key line %d was dropped", i)
		}
	}
	if n := strings.Count(s, "\n"+line); n < 25 || n > 32 {
		t.Fatalf("%d ordinary lines kept, want about 30", n)
	}
}

func TestListeningSockets(t *testing.T) {
	const head = "  sl  local_address rem_address   st\n"
	tcp := head + "   0: 0100007F:2382 00000000:0000 0A 0\n   1: 0100007F:2382 0100007F:9C40 01 0\n"
	if got := fmt.Sprint(listening("tcp", tcp)); got != "[tcp/127.0.0.1:9090]" {
		t.Error(got)
	}
	any6 := strings.Repeat("0", 32)
	if got := fmt.Sprint(listening("tcp6", head+"   0: "+any6+":1F90 "+any6+":0000 0A 0\n")); got != "[tcp6/[::]:8080]" {
		t.Error(got)
	}
	if got := fmt.Sprint(listening("udp", head+"   0: 00000000:0044 00000000:0000 07 0\n   1: 0A00003C:D431 08080808:0035 01 0\n")); got != "[udp/0.0.0.0:68]" {
		t.Error(got)
	}
	if got := listening("packet", "sk RefCnt Type Proto\nffff 3 3 0003 2 1 0 0 1\n"); len(got) != 1 {
		t.Error(got)
	}
}

func TestOnlyTemporaryFailuresAreRetried(t *testing.T) {
	exit := func(code string) error { return fmt.Errorf("x: %w", exec.Command("sh", "-c", "exit "+code).Run()) }
	for _, tc := range []struct {
		name  string
		fails int // attempts that fail before one succeeds
		err   error
		calls int
		ok    bool
	}{
		{"works at once", 0, nil, 1, true},
		{"network comes back", 3, exit("69"), 4, true},
		{"slow once", 1, errTimeout, 2, true},
		{"network stays away", 99, exit("69"), len(bootstrapDelays) + 1, false},
		{"keys cannot be opened", 99, exit("1"), 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls, waits := 0, 0
			_, err := retryTemporary(func() ([]byte, error) {
				if calls++; calls <= tc.fails {
					return nil, tc.err
				}
				return []byte("{}"), nil
			}, func(time.Duration) { waits++ })
			if calls != tc.calls || waits != calls-1 || (err == nil) != tc.ok {
				t.Fatalf("calls %d, waits %d, err %v", calls, waits, err)
			}
		})
	}
}
