package server

import (
	"errors"
	"log"
	"net"
	"sync"
	"syscall"

	"github.com/HeyNeerav/gobalancer/internal/backend"
	"github.com/HeyNeerav/gobalancer/internal/proxy"
)

type Balancer interface {
	Next() (*backend.Backend, error)
	Len() int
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

func dialBackend(clientConn net.Conn, b Balancer) {
	defer clientConn.Close()

	for range b.Len() {
		selectedBackend, err := b.Next()
		if err != nil {
			log.Printf("Backend selection error: %v", err)
			return
		}

		backendConn, err := net.Dial("tcp", selectedBackend.Addr)
		if err == nil {
			log.Printf("Connected client to backend %s", selectedBackend.Addr)
			handleConnection(clientConn, backendConn)
			return
		}

		log.Printf("Connection to backend %s failed: %v", selectedBackend.Addr, err)

		if errors.Is(err, syscall.ECONNREFUSED) {
			selectedBackend.Alive.Store(false)
		}
	}

	log.Printf("No available backend for client %s", clientConn.RemoteAddr())
}

func handleConnection(clientConn, backendConn net.Conn) {
	defer backendConn.Close()

	var wg sync.WaitGroup
	wg.Add(2)

	go proxy.Proxy(backendConn, clientConn, &wg)
	go proxy.Proxy(clientConn, backendConn, &wg)

	wg.Wait()
}
