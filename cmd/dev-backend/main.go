package main

import (
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
)

func handleConnection(conn net.Conn, prefix string) {
	defer conn.Close()

	slog.Info("Accepted connection", "remote_addr", conn.RemoteAddr().String())

	buff := make([]byte, 1024)

	for {
		n, err := conn.Read(buff)

		if n > 0 {
			message := append([]byte(prefix), buff[:n]...)
			_, writeErr := conn.Write(message)
			if writeErr != nil {
				slog.Error("Server write error", "error", writeErr)
				return
			}
		}

		if err != nil {
			if err != io.EOF {
				slog.Error("Read error", "error", err)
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
	slog.SetDefault(slog.Default().With("backend_id", *id))

	ln, err := net.Listen("tcp", fmt.Sprintf(":%d", *port))
	if err != nil {
		slog.Error("Failed to listen", "error", err)
		os.Exit(1)
	}

	slog.Info("Listening", "addr", ln.Addr().String())

	defer ln.Close()

	for {
		conn, err := ln.Accept()
		if err != nil {
			slog.Error("Accept error", "error", err)
			continue
		}

		go handleConnection(conn, prefix)
	}
}
