package balancer

import (
	"errors"
	"sync"
	"testing"

	"github.com/heyneerav/gobalancer/internal/backend"
)

func TestNewRoundRobinEmpty(t *testing.T) {
	rr, err := NewRoundRobin([]*backend.Backend{})

	if err != nil {
		if !errors.Is(err, ErrNoBackends) {
			t.Errorf("Unexpected error: %v", err)
		}
	} else {
		t.Errorf("Expected error, got nil")
	}

	if rr != nil {
		t.Errorf("Expected nil RoundRobin, got: %v", rr)
	}
}

func TestRoundRobinOrder(t *testing.T) {
	backends := []*backend.Backend{
		backend.NewBackend("127.0.0.1:1001", true),
		backend.NewBackend("127.0.0.1:1002", true),
		backend.NewBackend("127.0.0.1:1003", true),
	}

	rr, err := NewRoundRobin(backends)
	if err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}

	for i := range 6 {
		addr, err := rr.Next()
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}

		if addr != backends[i%len(backends)].Addr {
			t.Errorf("Expected backend %s, got %s", backends[i%len(backends)].Addr, addr)
		}
	}
}

func TestRoundRobinSkipUnhealthy(t *testing.T) {
	backends := []*backend.Backend{
		backend.NewBackend("127.0.0.1:1001", true),
		backend.NewBackend("127.0.0.1:1002", true),
		backend.NewBackend("127.0.0.1:1003", true),
	}

	rr, err := NewRoundRobin(backends)
	if err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}

	rr.MarkUnhealthy("127.0.0.1:1002")

	for range 6 {
		addr, err := rr.Next()
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}

		if addr == "127.0.0.1:1002" {
			t.Errorf("Expected non-unhealthy backend, got unhealthy backend: %s", addr)
		}
	}
}

func TestRoundRobinAllUnhealthy(t *testing.T) {
	backends := []*backend.Backend{
		backend.NewBackend("127.0.0.1:1001", true),
		backend.NewBackend("127.0.0.1:1002", true),
		backend.NewBackend("127.0.0.1:1003", true),
	}

	rr, err := NewRoundRobin(backends)
	if err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}

	rr.MarkUnhealthy("127.0.0.1:1001")
	rr.MarkUnhealthy("127.0.0.1:1002")
	rr.MarkUnhealthy("127.0.0.1:1003")

	addr, err := rr.Next()
	if err == nil {
		t.Errorf("Expected error, got nil")
	}

	if addr != "" {
		t.Errorf("Expected empty address, got: %s", addr)
	}
	if !errors.Is(err, ErrNoBackends) {
		t.Errorf("Expected ErrNoBackends, got: %v", err)
	}
}

func TestRoundRobinConcurrent(t *testing.T) {
	backends := []*backend.Backend{
		backend.NewBackend("127.0.0.1:1001", true),
		backend.NewBackend("127.0.0.1:1002", true),
		backend.NewBackend("127.0.0.1:1003", true),
		backend.NewBackend("127.0.0.1:1004", true),
		backend.NewBackend("127.0.0.1:1005", true),
		backend.NewBackend("127.0.0.1:1006", true),
		backend.NewBackend("127.0.0.1:1007", true),
		backend.NewBackend("127.0.0.1:1008", true),
		backend.NewBackend("127.0.0.1:1009", true),
		backend.NewBackend("127.0.0.1:1010", true),
	}

	rr, err := NewRoundRobin(backends)
	if err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}

	var wg sync.WaitGroup

	for i := range 50 {
		if i%10 == 0 {
			wg.Go(func() {
				rr.MarkUnhealthy(backends[i/10].Addr)
			})
		} else {
			wg.Go(func() {
				for range 10 {
					addr, err := rr.Next()
					if err != nil {
						t.Errorf("Unexpected error (%s): %v", addr, err)
					}
				}
			})
		}

	}

	wg.Wait()
}
