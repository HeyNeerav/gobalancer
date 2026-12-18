package health

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/heyneerav/gobalancer/internal/backend"
)

func TestNewCheckerValidation(t *testing.T) {
	b := []*backend.Backend{backend.NewBackend("127.0.0.1:1001", true)}

	tests := []struct {
		name               string
		interval           time.Duration
		timeout            time.Duration
		unhealthyThreshold int
		healthyThreshold   int
		wantErr            error
	}{
		{"valid config", 5 * time.Second, 2 * time.Second, 3, 2, nil},
		{"zero interval", 0, 2 * time.Second, 3, 2, ErrInvalidInterval},
		{"negative interval", -1 * time.Second, 2 * time.Second, 3, 2, ErrInvalidInterval},
		{"zero timeout", 5 * time.Second, 0, 3, 2, ErrInvalidTimeout},
		{"negative timeout", 5 * time.Second, -1 * time.Second, 3, 2, ErrInvalidTimeout},
		{"zero unhealthy threshold", 5 * time.Second, 2 * time.Second, 0, 2, ErrInvalidThreshold},
		{"negative healthy threshold", 5 * time.Second, 2 * time.Second, 3, -1, ErrInvalidThreshold},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ch, err := NewChecker(b, tt.interval, tt.timeout, tt.unhealthyThreshold, tt.healthyThreshold)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("got err %v, want %v", err, tt.wantErr)
			}
			if tt.wantErr != nil && ch != nil {
				t.Fatalf("expected nil checker on error, got %v", ch)
			}
			if tt.wantErr == nil && ch == nil {
				t.Fatalf("expected non-nil checker on valid config")
			}
		})
	}
}

func TestCheckerTCPProbe(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen: %v", err)
	}

	b := backend.NewBackend(ln.Addr().String(), true)
	ch, err := NewChecker([]*backend.Backend{b}, 50*time.Millisecond, 200*time.Millisecond, 2, 2)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if err := ch.probe(t.Context(), b); err != nil {
		t.Fatalf("expected probe to succeed against open listener, got: %v", err)
	}

	_ = ln.Close()

	if err := ch.probe(t.Context(), b); err == nil {
		t.Fatal("expected probe to fail against closed listener")
	}
}

func TestCheckerMarksUnhealthyAndRecovers(t *testing.T) {
	var healthy atomic.Bool
	healthy.Store(false)

	b := backend.NewBackend("127.0.0.1:0", true)
	ch, err := NewChecker([]*backend.Backend{b}, 15*time.Millisecond, 50*time.Millisecond, 2, 2)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	ch.probeFn = func(_ context.Context, _ *backend.Backend) error {
		if healthy.Load() {
			return nil
		}
		return errors.New("probe failed")
	}

	ctx, cancel := context.WithCancel(t.Context())
	ch.Start(ctx)
	defer ch.Wait()
	defer cancel()

	waitForState := func(want bool, deadline time.Duration) error {
		timeout := time.After(deadline)
		tick := time.NewTicker(5 * time.Millisecond)
		defer tick.Stop()

		for {
			select {
			case <-timeout:
				return errors.New("timeout waiting for backend state change")
			case <-tick.C:
				if b.Alive.Load() == want {
					return nil
				}
			}
		}
	}

	if err := waitForState(false, 500*time.Millisecond); err != nil {
		t.Fatalf("failed to wait for backend to become unhealthy: %v", err)
	}

	healthy.Store(true)

	if err := waitForState(true, 500*time.Millisecond); err != nil {
		t.Fatalf("failed to wait for backend to become healthy: %v", err)
	}
}

func TestCheckerShutdown(t *testing.T) {
	b := backend.NewBackend("127.0.0.1:0", true)
	ch, err := NewChecker([]*backend.Backend{b}, 50*time.Millisecond, 50*time.Millisecond, 2, 2)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	ch.Start(ctx)

	cancel()

	done := make(chan struct{})
	go func() {
		ch.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("Checker.Wait() did not return within 500ms after cancel")
	}
}
