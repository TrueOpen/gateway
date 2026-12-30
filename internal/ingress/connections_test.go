package ingress

import (
	"net"
	"sync/atomic"
	"testing"
)

func TestCountingListenerCountsOpenConnections(t *testing.T) {
	inner, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var open atomic.Int64
	ln := &countingListener{Listener: inner, open: &open}
	var conns []net.Conn
	for want := int64(1); want <= 2; want++ {
		client, err := net.Dial("tcp", ln.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		defer client.Close()
		conn, err := ln.Accept()
		if err != nil {
			t.Fatal(err)
		}
		conns = append(conns, conn)
		if got := open.Load(); got != want {
			t.Fatalf("open = %d, want %d", got, want)
		}
	}
	// net/http may close a connection more than once.
	_ = conns[0].Close()
	_ = conns[0].Close()
	if got := open.Load(); got != 1 {
		t.Fatalf("after closing one: %d", got)
	}
	_ = conns[1].Close()
	_ = ln.Close()
	if _, err := ln.Accept(); err == nil || open.Load() != 0 {
		t.Fatalf("after closing all: %v, open = %d", err, open.Load())
	}
}
