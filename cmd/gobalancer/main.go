package main

import (
	"fmt"
	"net"
	"bufio"
	"strings"
	"log"
)

func handleConnection(conn net.Conn) {
	defer conn.Close()

	reader := bufio.NewReader(conn)
	message, err := reader.ReadString('\n')
	if err != nil {
		log.Printf("Read error: %v", err)
		return
	}

	ackMsg := strings.TrimSpace(message) 
	response := fmt.Sprintf("ACK: %s\n", ackMsg)
	_, err = conn.Write([]byte(response))
	if err != nil {
			log.Printf("Server write error: %v", err)
	}

}

func main() {
	ln, err := net.Listen("tcp", ":1234")
	if (err != nil) {
		log.Println("Error:", err)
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