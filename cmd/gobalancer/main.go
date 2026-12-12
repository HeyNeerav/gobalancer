package main

import (
	"net"
	"io"
	"log"
)

func handleConnection(conn net.Conn) {
	defer conn.Close()

	buff := make([]byte, 1024)
	for {
		n, err := conn.Read(buff)

		if n > 0 {
			message := buff[:n]
			_, err = conn.Write(message)
			if err != nil {
				log.Printf("Server write error: %v", err)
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