package main

import (
	"net"
	"io"
	"log"
	"sync"
	"errors"
	"syscall"
)

type closeWriter interface {
	CloseWrite() error
}

func isClosedConnErr(err error) bool {
	return errors.Is(err, net.ErrClosed) || errors.Is(err, syscall.ENOTCONN)
}

func proxy(src, dst net.Conn, wg *sync.WaitGroup) {
	defer wg.Done()

	_, copyErr := io.Copy(dst, src)

	if halfConn, ok := dst.(closeWriter); ok {
		cwErr := halfConn.CloseWrite()
		if cwErr != nil && !isClosedConnErr(cwErr) {
			log.Printf("CloseWrite error: %v", cwErr)
		}
	}

	if copyErr != nil && !isClosedConnErr(copyErr) {
		log.Printf("Copy error (%s -> %s): %v", src.RemoteAddr(), dst.RemoteAddr(), copyErr)
	}
}

func handleConnection(clientConn net.Conn , backendConn net.Conn) {
	defer clientConn.Close()
	defer backendConn.Close()

	var wg sync.WaitGroup
	wg.Add(2)

	go proxy(backendConn, clientConn, &wg)
	go proxy(clientConn, backendConn, &wg)

	wg.Wait()
}

func main() {
	ln, err := net.Listen("tcp", ":1234")
	if (err != nil) {
		log.Fatal(err)
	}

	log.Printf("Listening on %s", ln.Addr().String())

	defer ln.Close()

	for {
		clientConn, clientErr := ln.Accept()
		if (clientErr != nil) {
			log.Println("Error:", clientErr)
			continue
		}

		backendConn, backendErr := net.Dial("tcp", "localhost:1235")
		if backendErr != nil {
			log.Printf("Backend connection error: %v", backendErr)

			clientConn.Close()
			continue
		}

		go handleConnection(clientConn, backendConn)
	}
}