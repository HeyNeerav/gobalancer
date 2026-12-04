package main

import "fmt"
import "net"

func handleConnection(conn net.Conn) {
	fmt.Println("Connection handled")
}

func main() {
	ln, err := net.Listen("tcp", "127.0.0.1:1234")
	if (err != nil) {
		fmt.Println("Error:", err)
	}

	for {
		conn, err := ln.Accept()
		if (err != nil) {
			fmt.Println("Error:", err)
		}

		go handleConnection(conn)
	}
}