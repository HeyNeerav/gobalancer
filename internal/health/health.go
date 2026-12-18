package health

import (
	"context"
	"log"
	"math/rand/v2"
	"net"
	"slices"
	"sync"
	"time"

	"github.com/heyneerav/gobalancer/internal/backend"
)

type Checker struct {
	backends []*backend.Backend

	wg       sync.WaitGroup
	interval time.Duration
	timeout  time.Duration

	unhealthyThreshold int
	healthyThreshold   int
}

func NewChecker(backends []*backend.Backend, interval, timeout time.Duration, unhealthyThreshold, healthyThreshold int) *Checker {
	return &Checker{
		backends: slices.Clone(backends),
		interval: interval,
		timeout:  timeout,

		unhealthyThreshold: unhealthyThreshold,
		healthyThreshold:   healthyThreshold,
	}
}

func (c *Checker) probe(ctx context.Context, b *backend.Backend) error {
	d := net.Dialer{Timeout: c.timeout}
	conn, err := d.DialContext(ctx, "tcp", b.Addr)

	if err != nil {
		return err
	}
	conn.Close()
	return nil
}

func (c *Checker) monitor(ctx context.Context, b *backend.Backend) {
	jitterTimer := time.NewTimer(rand.N(c.interval))

	select {
	case <-jitterTimer.C:
	case <-ctx.Done():
		jitterTimer.Stop()
		return
	}

	var failures, successes int

	check := func() {
		err := c.probe(ctx, b)
		if err != nil {

			if ctx.Err() != nil {
				return
			}

			failures++
			successes = 0

			if failures >= c.unhealthyThreshold && b.Alive.Swap(false) {
				log.Printf("Backend %s is down: %v", b.Addr, err)
			}

			return
		}
		failures = 0
		successes++

		if successes >= c.healthyThreshold && !b.Alive.Swap(true) {
			log.Printf("Backend %s is up", b.Addr)
		}
	}

	ticker := time.NewTicker(c.interval)
	defer ticker.Stop()

	check()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			check()
		}
	}

}

func (c *Checker) Start(ctx context.Context) {

	for _, b := range c.backends {
		c.wg.Go(func() {
			c.monitor(ctx, b)
		})
	}
}

func (c *Checker) Wait() {
	c.wg.Wait()
}
