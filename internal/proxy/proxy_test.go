package proxy

import (
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

func TestIsClosedConnErr(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{"net.ErrClosed", net.ErrClosed, true},
		{"wrapped net.ErrClosed", fmt.Errorf("read failed: %w", net.ErrClosed), true},
		{"ENOTCONN", syscall.ENOTCONN, true},
		{"EPIPE", syscall.EPIPE, true},
		{"ECONNRESET", syscall.ECONNRESET, true},
		{"unexpected error", errors.New("boom"), false},
		{"nil error", nil, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := isClosedConnErr(tt.err); got != tt.want {
				t.Errorf("isClosedConnErr(%v) = %v, want %v", tt.err, got, tt.want)
			}
		})
	}
}

func TestProxyPropagatesHalfClose(t *testing.T) {
	backendLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen for backend: %v", err)
	}
	t.Cleanup(func() { _ = backendLn.Close() })

	const req = "request-before-half-close"
	const resp = "response-after-half-close"

	backendDone := make(chan error, 1)
	go func() {
		conn, err := backendLn.Accept()
		if err != nil {
			backendDone <- err
			return
		}
		defer conn.Close()

		data, err := io.ReadAll(conn)
		if err != nil {
			backendDone <- err
			return
		}
		if string(data) != req {
			backendDone <- fmt.Errorf("backend got %q, want %q", string(data), req)
			return
		}
		_, err = conn.Write([]byte(resp))
		backendDone <- err
	}()

	proxyLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen for proxy: %v", err)
	}
	t.Cleanup(func() { _ = proxyLn.Close() })

	go func() {
		clientConn, err := proxyLn.Accept()
		if err != nil {
			return
		}
		defer clientConn.Close()

		backendConn, err := net.DialTimeout("tcp", backendLn.Addr().String(), 1*time.Second)
		if err != nil {
			return
		}
		defer backendConn.Close()

		var wg sync.WaitGroup
		wg.Go(func() { Proxy(clientConn, backendConn) })
		wg.Go(func() { Proxy(backendConn, clientConn) })
		wg.Wait()
	}()

	clientConn, err := net.DialTimeout("tcp", proxyLn.Addr().String(), 1*time.Second)
	if err != nil {
		t.Fatalf("failed to dial proxy: %v", err)
	}
	defer clientConn.Close()

	if err := clientConn.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatalf("failed to set deadline: %v", err)
	}

	if _, err := clientConn.Write([]byte(req)); err != nil {
		t.Fatalf("write failed: %v", err)
	}

	tcpConn := clientConn.(*net.TCPConn)
	if err := tcpConn.CloseWrite(); err != nil {
		t.Fatalf("CloseWrite failed: %v", err)
	}

	got, err := io.ReadAll(clientConn)
	if err != nil {
		t.Fatalf("ReadAll failed: %v", err)
	}
	if string(got) != resp {
		t.Fatalf("client got %q, want %q", string(got), resp)
	}

	if err := <-backendDone; err != nil {
		t.Fatalf("backend error: %v", err)
	}
}

type fakeConn struct {
	net.Conn
	readErr error
	closed  atomic.Bool
}

func (f *fakeConn) Read(_ []byte) (int, error) {
	return 0, f.readErr
}

func (f *fakeConn) Write(p []byte) (int, error) {
	return len(p), nil
}

func (f *fakeConn) Close() error {
	f.closed.Store(true)
	return nil
}

func (f *fakeConn) RemoteAddr() net.Addr {
	return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 12345}
}

func TestProxyCopyErrorClosesBothConns(t *testing.T) {
	src := &fakeConn{readErr: errors.New("simulated read error")}
	dst := &fakeConn{}

	Proxy(src, dst)

	if !src.closed.Load() {
		t.Error("expected src connection to be closed on copy error")
	}
	if !dst.closed.Load() {
		t.Error("expected dst connection to be closed on copy error")
	}
}

type closeWriteErrConn struct {
	net.Conn
	cwErr  error
	cwCall atomic.Bool
}

func (c *closeWriteErrConn) CloseWrite() error {
	c.cwCall.Store(true)
	return c.cwErr
}

func (c *closeWriteErrConn) Write(p []byte) (int, error) {
	return len(p), nil
}

func (c *closeWriteErrConn) Close() error {
	return nil
}

func (c *closeWriteErrConn) RemoteAddr() net.Addr {
	return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 54321}
}

func TestProxyCallsCloseWriteOnCleanEOF(t *testing.T) {
	src := &fakeConn{readErr: io.EOF}
	dst := &closeWriteErrConn{cwErr: errors.New("close write failed")}

	Proxy(src, dst)

	if !dst.cwCall.Load() {
		t.Error("expected CloseWrite to be called on clean EOF")
	}
	if src.closed.Load() {
		t.Error("did not expect src to be closed on clean EOF")
	}
}
