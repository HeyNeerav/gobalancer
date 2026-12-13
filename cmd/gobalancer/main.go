package main

import (
	"net"
	"io"
	"log"
)

func handleConnection(conn net.Conn) {
	defer conn.Close()

	buff := make([]byte, 1024)

	backendConn, backendErr := net.Dial("tcp", "localhost:1235")
	if backendErr != nil {
		log.Printf("Backend connection error: %v", backendErr)
		return
	}

	log.Printf("Connected to backend: %s", backendConn.RemoteAddr())

	defer backendConn.Close()


	for {
		n, err := conn.Read(buff)

		if n > 0 {
			message := buff[:n]
			_, writeErr := conn.Write(message)
			if writeErr != nil {
				log.Printf("Server write error: %v", writeErr)
				return
			}
		}

		if err != nil {
			if err != io.EOF {
				log.Printf("Read error: %v", err)
			}
			return
		}
	}
}

func main() {
	ln, err := net.Listen("tcp", ":1234")
	if (err != nil) {
		log.Fatal(err)
	}

	log.Printf("Listening on %s", ln.Addr().String())

	defer ln.Close()

	for {
		conn, err := ln.Accept()
		if (err != nil) {
			log.Println("Error:", err)
			continue
		}

		go handleConnection(conn)
	}
}