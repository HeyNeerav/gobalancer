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

func getFreeAddr(t *testing.T) string {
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

func waitForServer(t *testing.T, addr string) net.Conn {
	t.Helper()
	deadline := time.Now().Add(1 * time.Second)
	for time.Now().Before(deadline) {
		conn, err := net.DialTimeout("tcp", addr, 50*time.Millisecond)
		if err == nil {
			return conn
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("server on %s did not accept connections in time", addr)
	return nil
}

func TestServerEchoRoundTrip(t *testing.T) {
	backendAddr := startEchoBackend(t)
	serverAddr := getFreeAddr(t)

	srv := New(serverAddr, &fakeBalancer{addrs: []string{backendAddr}})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	errCh := make(chan error, 1)
	go func() { errCh <- srv.Run(ctx) }()

	conn := waitForServer(t, serverAddr)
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

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("server returned error: %v", err)
		}
	case <-time.After(1 * time.Second):
		t.Fatal("server did not shut down in time")
	}
}

func TestServerSkipsDuplicatesAndMarksUnhealthy(t *testing.T) {
	deadAddr := getFreeAddr(t)
	healthyAddr := startEchoBackend(t)
	serverAddr := getFreeAddr(t)

	fb := &fakeBalancer{
		addrs: []string{deadAddr, deadAddr, deadAddr, healthyAddr},
	}

	srv := New(serverAddr, fb)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	errCh := make(chan error, 1)
	go func() { errCh <- srv.Run(ctx) }()

	conn := waitForServer(t, serverAddr)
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

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("server returned error: %v", err)
		}
	case <-time.After(1 * time.Second):
		t.Fatal("server did not shut down in time")
	}
}

func TestServerGracefulShutdown(t *testing.T) {
	backendAddr := startEchoBackend(t)
	serverAddr := getFreeAddr(t)

	srv := New(serverAddr, &fakeBalancer{addrs: []string{backendAddr}})
	ctx, cancel := context.WithCancel(t.Context())

	errCh := make(chan error, 1)
	go func() { errCh <- srv.Run(ctx) }()

	conn := waitForServer(t, serverAddr)

	cancel()
	time.Sleep(20 * time.Millisecond)
	_ = conn.Close()

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("expected nil error on shutdown, got %v", err)
		}
	case <-time.After(1 * time.Second):
		t.Fatal("server did not drain and exit within 1s")
	}
}
