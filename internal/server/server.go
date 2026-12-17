package server

import (
	"errors"
	"log"
	"net"
	"sync"
	"syscall"
	"time"

	"github.com/HeyNeerav/gobalancer/internal/balancer"
	"github.com/HeyNeerav/gobalancer/internal/proxy"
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

func (s *Server) Run() error {
	ln, err := net.Listen("tcp", s.addr)
	if err != nil {
		return err
	}
	defer ln.Close()

	log.Printf("Listening on %s", ln.Addr())

	for {
		clientConn, err := ln.Accept()
		if err != nil {
			log.Printf("Accept error: %v", err)
			continue
		}

		go dialBackend(clientConn, s.balancer)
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

func dialBackend(clientConn net.Conn, b Balancer) {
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

		backendConn, err := net.DialTimeout("tcp", addr, dialTimeout)
		if err == nil {
			log.Printf("Connected client to backend %s", addr)
			handleConnection(clientConn, backendConn)
			return
		}

		log.Printf("Connection to backend %s failed: %v", addr, err)

		if isBackendDownErr(err) {
			log.Printf("Marking backend %s as unhealthy", addr)
			b.MarkUnhealthy(addr)
		}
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
