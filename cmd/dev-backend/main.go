package main

import (
	"net"
	"log"
)

func handleConnection(conn net.Conn) {
	defer conn.Close()

	log.Printf("Backend: Accepted connection from %s", conn.RemoteAddr().String())
}

func main() {
	ln, err := net.Listen("tcp", ":1235")
	if (err != nil) {
		log.Fatal(err)
	}

	log.Printf("Backend: Listening on %s", ln.Addr().String())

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