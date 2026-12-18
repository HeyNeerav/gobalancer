package server

import (
	"context"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/heyneerav/gobalancer/internal/balancer"
)

type fakeBalancer struct {
	mu     sync.Mutex
	addrs  []string
	idx    int
	marked []string
}

func (f *fakeBalancer) Next() (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.idx >= len(f.addrs) {
		return "", balancer.ErrNoBackends
	}
	addr := f.addrs[f.idx]
	f.idx++
	return addr, nil
}

func (f *fakeBalancer) MarkUnhealthy(addr string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.marked = append(f.marked, addr)
}

func (f *fakeBalancer) markedList() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]string, len(f.marked))
	copy(out, f.marked)
	return out
}

func getClosedAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to allocate free port: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

func startEchoBackend(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to start echo backend: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				_, _ = io.Copy(c, c)
			}(conn)
		}
	}()

	return ln.Addr().String()
}

func startServer(t *testing.T, b Balancer, shutdownWait time.Duration) (string, context.CancelFunc, <-chan error) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen: %v", err)
	}

	srv := New(ln.Addr().String(), b)
	if shutdownWait > 0 {
		srv.shutdownWait = shutdownWait
	}

	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)

	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.Serve(ctx, ln)
	}()

	return ln.Addr().String(), cancel, errCh
}

func waitForShutdown(t *testing.T, errCh <-chan error) {
	t.Helper()
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("server returned error: %v", err)
		}
	case <-time.After(1 * time.Second):
		t.Fatal("server did not shut down in time")
	}
}

func waitForListenerClosed(t *testing.T, addr string) {
	t.Helper()
	deadline := time.Now().Add(1 * time.Second)
	for time.Now().Before(deadline) {
		conn, err := net.DialTimeout("tcp", addr, 20*time.Millisecond)
		if err != nil {
			return
		}
		_ = conn.Close()
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("listener on %s still accepting connections after cancel", addr)
}

func TestServerEchoRoundTrip(t *testing.T) {
	backendAddr := startEchoBackend(t)
	serverAddr, cancel, errCh := startServer(t, &fakeBalancer{addrs: []string{backendAddr}}, 0)

	conn, err := net.DialTimeout("tcp", serverAddr, 1*time.Second)
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	defer conn.Close()

	want := "hello gobalancer"
	if _, err := conn.Write([]byte(want)); err != nil {
		t.Fatalf("write failed: %v", err)
	}

	buf := make([]byte, len(want))
	if _, err := io.ReadFull(conn, buf); err != nil {
		t.Fatalf("read failed: %v", err)
	}
	if string(buf) != want {
		t.Fatalf("got %q, want %q", string(buf), want)
	}

	_ = conn.Close()
	cancel()
	waitForShutdown(t, errCh)
}

func TestServerSkipsDuplicatesAndMarksUnhealthy(t *testing.T) {
	deadAddr := getClosedAddr(t)
	healthyAddr := startEchoBackend(t)

	fb := &fakeBalancer{
		addrs: []string{deadAddr, deadAddr, deadAddr, healthyAddr},
	}

	serverAddr, cancel, errCh := startServer(t, fb, 0)

	conn, err := net.DialTimeout("tcp", serverAddr, 1*time.Second)
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	defer conn.Close()

	msg := "failover works"
	if _, err := conn.Write([]byte(msg)); err != nil {
		t.Fatalf("write failed: %v", err)
	}

	buf := make([]byte, len(msg))
	if _, err := io.ReadFull(conn, buf); err != nil {
		t.Fatalf("read failed: %v", err)
	}
	if string(buf) != msg {
		t.Fatalf("got %q, want %q", string(buf), msg)
	}

	marked := fb.markedList()
	if len(marked) != 1 || marked[0] != deadAddr {
		t.Fatalf("expected [%s] to be marked unhealthy once, got %v", deadAddr, marked)
	}

	_ = conn.Close()
	cancel()
	waitForShutdown(t, errCh)
}

func TestServerGracefulShutdownDrainsInFlight(t *testing.T) {
	received := make(chan struct{})
	release := make(chan struct{})
	msg := "in-flight data"

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to start backend: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })

	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()

		buf := make([]byte, len(msg))
		if _, err := io.ReadFull(conn, buf); err != nil {
			return
		}
		close(received)
		<-release
		_, _ = conn.Write(buf)
	}()

	serverAddr, cancel, errCh := startServer(t, &fakeBalancer{addrs: []string{ln.Addr().String()}}, 2*time.Second)

	conn, err := net.DialTimeout("tcp", serverAddr, 1*time.Second)
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	defer conn.Close()

	if _, err := conn.Write([]byte(msg)); err != nil {
		t.Fatalf("write failed: %v", err)
	}

	select {
	case <-received:
	case <-time.After(1 * time.Second):
		t.Fatal("backend did not receive in-flight data")
	}

	cancel()
	waitForListenerClosed(t, serverAddr)

	select {
	case err := <-errCh:
		t.Fatalf("server exited before in-flight connection drained: %v", err)
	default:
	}

	close(release)

	buf := make([]byte, len(msg))
	if _, err := io.ReadFull(conn, buf); err != nil {
		t.Fatalf("failed to read drained response: %v", err)
	}
	if string(buf) != msg {
		t.Fatalf("got %q, want %q", string(buf), msg)
	}

	_ = conn.Close()
	waitForShutdown(t, errCh)
}

func TestServerGracefulShutdownTimeoutForceCloses(t *testing.T) {
	accepted := make(chan struct{})
	backendDone := make(chan struct{})
	t.Cleanup(func() { close(backendDone) })

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to start backend: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })

	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		close(accepted)
		<-backendDone
	}()

	serverAddr, cancel, errCh := startServer(t, &fakeBalancer{addrs: []string{ln.Addr().String()}}, 50*time.Millisecond)

	conn, err := net.DialTimeout("tcp", serverAddr, 1*time.Second)
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	defer conn.Close()

	select {
	case <-accepted:
	case <-time.After(1 * time.Second):
		t.Fatal("backend did not accept connection")
	}

	cancel()
	waitForShutdown(t, errCh)

	if err := conn.SetReadDeadline(time.Now().Add(500 * time.Millisecond)); err != nil {
		t.Fatalf("failed to set read deadline: %v", err)
	}
	buf := make([]byte, 1)
	if _, err := conn.Read(buf); err == nil {
		t.Fatal("expected hung client connection to be closed after shutdown timeout")
	}
}
