package backend

import "sync/atomic"

type Backend struct {
	Addr         string
	Alive        atomic.Bool
}

func NewBackend(addr string, alive bool) *Backend {
	b := &Backend{
		Addr: addr,
	}
	b.Alive.Store(alive)
	return b
}