package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/heyneerav/gobalancer/internal/backend"
	"github.com/heyneerav/gobalancer/internal/balancer"
	"github.com/heyneerav/gobalancer/internal/health"
	"github.com/heyneerav/gobalancer/internal/server"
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

	ch, err := health.NewChecker(backends, 5*time.Second, 2*time.Second, 3, 2)
	if err != nil {
		log.Fatal(err)
	}

	rr, err := balancer.NewRoundRobin(backends)
	if err != nil {
		log.Fatal(err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	ch.Start(ctx)

	srv := server.New(listenAddr, rr)
	if err := srv.Run(ctx); err != nil {
		log.Printf("Server error: %v", err)
		stop()
		ch.Wait()
		os.Exit(1)
	}

	ch.Wait()
	log.Println("Shutdown Completed")
}
