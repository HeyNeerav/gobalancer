package main

import (
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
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

func runHTTP(addr string, id, port int) {
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		slog.Info("Handled HTTP request", "method", r.Method, "path", r.URL.Path, "remote_addr", r.RemoteAddr)
		w.Header().Set("X-Backend-ID", fmt.Sprintf("%d", id))
		fmt.Fprintf(w, "Backend %d (:%d)\n", id, port)
	})

	slog.Info("Listening (HTTP)", "addr", addr)
	if err := http.ListenAndServe(addr, mux); err != nil {
		slog.Error("HTTP server error", "error", err)
		os.Exit(1)
	}
}

func main() {
	id := flag.Int("id", 1, "Backend server ID")
	port := flag.Int("p", 1235, "Port to listen on")
	httpMode := flag.Bool("http", false, "Run as HTTP server instead of raw TCP echo")
	flag.Parse()

	slog.SetDefault(slog.Default().With("backend_id", *id))
	addr := fmt.Sprintf(":%d", *port)

	if *httpMode {
		runHTTP(addr, *id, *port)
		return
	}

	prefix := fmt.Sprintf("Backend %d: ", *id)

	ln, err := net.Listen("tcp", addr)
	if err != nil {
		slog.Error("Failed to listen", "error", err)
		os.Exit(1)
	}

	slog.Info("Listening (TCP)", "addr", ln.Addr().String())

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
