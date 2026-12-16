package main

import (
	"log"
	"strconv"

	"github.com/HeyNeerav/gobalancer/internal/backend"
	"github.com/HeyNeerav/gobalancer/internal/balancer"
	"github.com/HeyNeerav/gobalancer/internal/server"
)

const (
	listenAddr = ":1234"
)

func main() {

	var backends []*backend.Backend

	for i := range 3 {
		addr := "127.0.0.1:" + strconv.Itoa(1235+i)
		backends = append(backends, backend.NewBackend(addr, true))
	}

	rr, rrErr := balancer.NewRoundRobin(backends)
	if rrErr != nil {
		log.Fatal(rrErr)
	}

	srv := server.New(listenAddr, rr)
	srvErr := srv.Run()
	if srvErr != nil {
		log.Fatal(srvErr)
	}
}
