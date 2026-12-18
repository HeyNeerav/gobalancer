package server

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"sync"
	"syscall"
	"time"

	"github.com/heyneerav/gobalancer/internal/balancer"
	"github.com/heyneerav/gobalancer/internal/proxy"
)

type Balancer interface {
	Next() (string, error)
	MarkUnhealthy(addr string)
}

type Server struct {
	addr         string
	balancer     Balancer
	shutdownWait time.Duration
}

func New(addr string, b Balancer) *Server {
	return &Server{
		addr:         addr,
		balancer:     b,
		shutdownWait: defaultShutdownWait,
	}
}

type connTracker struct {
	mu     sync.Mutex
	closed bool
	conns  map[net.Conn]struct{}
}

func newConnTracker() *connTracker {
	return &connTracker{conns: make(map[net.Conn]struct{})}
}

func (ct *connTracker) add(c net.Conn) bool {
	ct.mu.Lock()
	if ct.closed {
		ct.mu.Unlock()
		_ = c.Close()
		return false
	}
	ct.conns[c] = struct{}{}
	ct.mu.Unlock()
	return true
}

func (ct *connTracker) remove(c net.Conn) {
	ct.mu.Lock()
	delete(ct.conns, c)
	ct.mu.Unlock()
}

func (ct *connTracker) closeAll() {
	ct.mu.Lock()
	ct.closed = true

	conns := make([]net.Conn, 0, len(ct.conns))
	for c := range ct.conns {
		conns = append(conns, c)
	}

	clear(ct.conns)
	ct.mu.Unlock()

	for _, c := range conns {
		_ = c.Close()
	}
}

const (
	dialTimeout         = 2 * time.Second
	dialAttempts        = 3
	defaultShutdownWait = 10 * time.Second
	initialDelay        = 5 * time.Millisecond
)

var keepAliveConfig = net.KeepAliveConfig{
	Enable:   true,
	Idle:     15 * time.Second,
	Interval: 5 * time.Second,
	Count:    3,
}

func (s *Server) Run(ctx context.Context) error {
	lc := net.ListenConfig{
		KeepAliveConfig: keepAliveConfig,
	}

	ln, err := lc.Listen(ctx, "tcp", s.addr)
	if err != nil {
		return err
	}

	return s.Serve(ctx, ln)
}

func (s *Server) Serve(ctx context.Context, ln net.Listener) error {
	var wg sync.WaitGroup
	ct := newConnTracker()

	wait := s.shutdownWait
	if wait <= 0 {
		wait = defaultShutdownWait
	}

	go func() {
		<-ctx.Done()
		slog.Info("Shutting down server", "addr", ln.Addr())
		ln.Close()
	}()

	defer ln.Close()

	slog.Info("Listening", "addr", ln.Addr())

	sem := make(chan struct{}, 100)
	var tempDelay time.Duration

	for {
		clientConn, err := ln.Accept()

		if err != nil {
			if ctx.Err() != nil {
				done := make(chan struct{})
				go func() {
					wg.Wait()
					close(done)
				}()

				timer := time.NewTimer(wait)
				defer timer.Stop()

				select {
				case <-done:
					slog.Info("Server shutdown complete")
					return nil
				case <-timer.C:
					slog.Warn("Server shutdown timed out")
					ct.closeAll()
					<-done
					return nil
				}
			}

			if tempDelay == 0 {
				tempDelay = initialDelay
			} else {
				tempDelay *= 2
			}

			tempDelay = min(tempDelay, 1*time.Second)

			slog.Error("Accept error", "error", err)

			timer := time.NewTimer(tempDelay)

			select {
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
			}

			continue
		}

		tempDelay = 0

		select {
		case sem <- struct{}{}:
			wg.Go(func() {
				defer func() { <-sem }()
				dialBackend(ctx, ct, clientConn, s.balancer)
			})
		default:
			clientConn.Close()
			slog.Warn("Too many concurrent connections, rejecting client", "remote_addr", clientConn.RemoteAddr())
		}
	}

}

func isBackendDownErr(err error) bool {
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return true
	}

	return errors.Is(err, syscall.ECONNREFUSED) ||
		errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, syscall.EHOSTUNREACH) ||
		errors.Is(err, syscall.ENETUNREACH) ||
		errors.Is(err, syscall.EHOSTDOWN)
}

func dialBackend(ctx context.Context, ct *connTracker, clientConn net.Conn, b Balancer) {
	if !ct.add(clientConn) {
		return
	}
	defer ct.remove(clientConn)
	defer clientConn.Close()

	tried := make(map[string]struct{}, dialAttempts)

	for picks := 0; picks < dialAttempts*3 && len(tried) < dialAttempts; picks++ {
		addr, err := b.Next()

		if err != nil {
			if errors.Is(err, balancer.ErrNoBackends) {
				break
			}
			slog.Error("Backend selection error", "error", err)
			return
		}

		if _, ok := tried[addr]; ok {
			continue
		}

		tried[addr] = struct{}{}

		d := net.Dialer{
			Timeout:         dialTimeout,
			KeepAliveConfig: keepAliveConfig,
		}

		backendConn, err := d.DialContext(ctx, "tcp", addr)

		if err != nil {
			if ctx.Err() != nil {
				return
			}

			slog.Warn("Connection to backend failed", "addr", addr, "error", err)

			if isBackendDownErr(err) {
				slog.Warn("Marking backend as unhealthy", "addr", addr)
				b.MarkUnhealthy(addr)
			}
			continue
		}

		handleConnection(ct, clientConn, backendConn)
		return
	}

	slog.Error("No available backend for client", "remote_addr", clientConn.RemoteAddr())
}

func handleConnection(ct *connTracker, clientConn, backendConn net.Conn) {
	if !ct.add(backendConn) {
		return
	}
	defer ct.remove(backendConn)
	defer backendConn.Close()

	var wg sync.WaitGroup

	wg.Go(func() {
		proxy.Proxy(backendConn, clientConn)
	})

	wg.Go(func() {
		proxy.Proxy(clientConn, backendConn)
	})

	wg.Wait()
}
