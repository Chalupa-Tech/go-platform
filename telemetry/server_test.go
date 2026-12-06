package telemetry

import (
	"io"
	"net"
	"sync"
	"testing"
	"time"
)

// pipeListener hands the server in-memory connections, so the test needs no port.
type pipeListener struct {
	conns chan net.Conn
	done  chan struct{}
	once  sync.Once
}

func (l *pipeListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.conns:
		return c, nil
	case <-l.done:
		return nil, net.ErrClosed
	}
}

func (l *pipeListener) Close() error {
	l.once.Do(func() { close(l.done) })
	return nil
}

func (l *pipeListener) Addr() net.Addr { return &net.UnixAddr{Name: "pipe", Net: "unix"} }

// A client that never finishes its request headers is cut off.
func TestServerClosesAHalfSentRequest(t *testing.T) {
	s := NewServer("")
	if s.srv.ReadHeaderTimeout != 5*time.Second {
		t.Fatalf("ReadHeaderTimeout = %v, want 5s", s.srv.ReadHeaderTimeout)
	}
	l := &pipeListener{conns: make(chan net.Conn), done: make(chan struct{})}
	go func() { _ = s.srv.Serve(l) }()
	t.Cleanup(func() { _ = s.srv.Close() })

	client, server := net.Pipe()
	t.Cleanup(func() { _ = client.Close() })
	l.conns <- server
	start := time.Now()
	_ = client.SetDeadline(start.Add(15 * time.Second))
	if _, err := client.Write([]byte("GET /healthz HTTP/1.1\r\nHost: admin\r\n")); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadAll(client); err != nil {
		t.Fatalf("want the server to close the connection, got %v", err)
	}
	if took := time.Since(start); took < 4*time.Second {
		t.Fatalf("closed after %v, before the header deadline", took)
	}
}
