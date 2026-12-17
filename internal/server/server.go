package server

import (
	"context"
	"errors"
	"log"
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
	addr     string
	balancer Balancer
}

func New(addr string, b Balancer) *Server {
	return &Server{
		addr:     addr,
		balancer: b,
	}
}

const (
	dialTimeout  = 2 * time.Second
	dialAttempts = 3
)

func (s *Server) Run(ctx context.Context) error {
	var wg sync.WaitGroup

	ln, err := net.Listen("tcp", s.addr)
	if err != nil {
		return err
	}

	go func() {
		<-ctx.Done()
		log.Printf("Shutting down server on %s", ln.Addr())
		ln.Close()
	}()

	defer ln.Close()

	log.Printf("Listening on %s", ln.Addr())

	for {
		clientConn, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil {
				wg.Wait()
				return nil
			}

			log.Printf("Accept error: %v", err)
			continue
		}

		wg.Go(func() {
			dialBackend(ctx, clientConn, s.balancer)
		})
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

func dialBackend(ctx context.Context, clientConn net.Conn, b Balancer) {
	defer clientConn.Close()

	for range dialAttempts {
		addr, err := b.Next()

		if err != nil {
			if errors.Is(err, balancer.ErrNoBackends) {
				break
			}
			log.Printf("Backend selection error: %v", err)
			return
		}

		d := net.Dialer{Timeout: dialTimeout}

		backendConn, err := d.DialContext(ctx, "tcp", addr)

		if err != nil {
			if ctx.Err() != nil {
				return
			}

			log.Printf("Connection to backend %s failed: %v", addr, err)

			if isBackendDownErr(err) {
				log.Printf("Marking backend %s as unhealthy", addr)
				b.MarkUnhealthy(addr)
			}

			continue
		}

		handleConnection(clientConn, backendConn)
		return
	}

	log.Printf("No available backend for client %s", clientConn.RemoteAddr())
}

func handleConnection(clientConn, backendConn net.Conn) {
	defer backendConn.Close()

	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		proxy.Proxy(backendConn, clientConn)
	}()

	go func() {
		defer wg.Done()
		proxy.Proxy(clientConn, backendConn)
	}()

	wg.Wait()
}
