package balancer

import (
	"errors"
	"sync/atomic"

	"github.com/HeyNeerav/gobalancer/internal/backend"
)

type RoundRobin struct {
	backends []*backend.Backend
	counter  atomic.Uint64
}

func NewRoundRobin(backends []*backend.Backend) (*RoundRobin, error) {
	if len(backends) == 0 {
		return nil, errors.New("no backends available")
	}

	return &RoundRobin{
		backends: backends,
	}, nil
}

func (rr *RoundRobin) Len() int {
	return len(rr.backends)
}

func (rr *RoundRobin) MarkUnhealthy(addr string) {
	for _, b := range rr.backends {
		if b.Addr == addr {
			b.Alive.Store(false)
			return
		}
	}
}

func (rr *RoundRobin) Next() (string, error) {
	n := uint64(len(rr.backends))

	if n == 0 {
		return "", errors.New("no backends available")
	}

	start := rr.counter.Add(1) - 1

	for i := range n {
		selected := int((start + i) % n)
		b := rr.backends[selected]

		if b.Alive.Load() {
			return b.Addr, nil
		}

	}

	return "", errors.New("no backends available")
}
