package ingress

import (
	"net"
	"sync"
	"sync/atomic"
)

// OpenConnections returns how many connections the ingress port holds open.
func (s *Server) OpenConnections() int64 { return s.connections.Load() }

// countingListener counts the connections it accepted that are not closed yet. It counts at the
// socket, so connections taken over by HTTP/2 are included.
type countingListener struct {
	net.Listener
	open *atomic.Int64
}

func (l *countingListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	l.open.Add(1)
	return &countedConn{Conn: conn, closed: sync.OnceFunc(func() { l.open.Add(-1) })}, nil
}

type countedConn struct {
	net.Conn
	closed func()
}

func (c *countedConn) Close() error {
	c.closed()
	return c.Conn.Close()
}
