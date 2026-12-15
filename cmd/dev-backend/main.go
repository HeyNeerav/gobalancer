package main

import (
	"net"
	"io"
	"log"
	"flag"
	"fmt"
)

func handleConnection(conn net.Conn, prefix string) {
	defer conn.Close()

	log.Printf("Accepted connection from %s", conn.RemoteAddr().String())

	buff := make([]byte, 1024)

	for {
		n, err := conn.Read(buff)

		if n > 0 {
			message := append([]byte(prefix), buff[:n]...)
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
	id := flag.Int("id", 1, "Backend server ID")
	port := flag.Int("p", 1235, "Port to listen on")
	flag.Parse()

	prefix := fmt.Sprintf("Backend %d: ", *id)

	ln, err := net.Listen("tcp", fmt.Sprintf(":%d", *port))
	if (err != nil) {
		log.Fatal(err)
	}

	log.SetPrefix(prefix)

	log.Printf("Listening on %s", ln.Addr().String())

	defer ln.Close()

	for {
		conn, err := ln.Accept()
		if (err != nil) {
			log.Println("Error:", err)
			continue
		}

		go handleConnection(conn, prefix)
	}
}