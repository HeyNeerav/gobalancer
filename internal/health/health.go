package health

import (
	"context"
	"log"
	"net"
	"slices"
	"time"

	"github.com/HeyNeerav/gobalancer/internal/backend"
)

type Checker struct {
	backends []*backend.Backend

	interval time.Duration
	timeout  time.Duration
}

func NewChecker(backends []*backend.Backend, interval, timeout time.Duration) *Checker {
	return &Checker{
		backends: slices.Clone(backends),
		interval: interval,
		timeout:  timeout,
	}
}

func (c *Checker) checkBackend(ctx context.Context, b *backend.Backend) {
	var d net.Dialer
	d.Timeout = c.timeout
	conn, err := d.DialContext(ctx, "tcp", b.Addr)

	if err != nil {
		if ctx.Err() != nil {
			return
		}

		if b.Alive.Swap(false) {
			log.Printf("Backend %s is down: %v", b.Addr, err)
		}

		return
	}

	conn.Close()
	if !b.Alive.Swap(true) {
		log.Printf("Backend %s is up", b.Addr)
	}
}

func (c *Checker) Start(ctx context.Context) {

	for _, b := range c.backends {
		go func(b *backend.Backend) {
			ticker := time.NewTicker(c.interval)
			defer ticker.Stop()

			c.checkBackend(ctx, b)

			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					c.checkBackend(ctx, b)
				}
			}
		}(b)
	}

}
