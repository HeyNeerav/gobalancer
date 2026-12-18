package health

import (
	"context"
	"errors"
	"log/slog"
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

	probeFn func(ctx context.Context, b *backend.Backend) error
}

var (
	ErrInvalidInterval  = errors.New("health checker interval must be greater than 0")
	ErrInvalidTimeout   = errors.New("health checker timeout must be greater than 0")
	ErrInvalidThreshold = errors.New("health checker thresholds must be at least 1")
)

func NewChecker(backends []*backend.Backend, interval time.Duration, timeout time.Duration, unhealthyThreshold int, healthyThreshold int) (*Checker, error) {

	if interval <= 0 {
		return nil, ErrInvalidInterval
	}

	if timeout <= 0 {
		return nil, ErrInvalidTimeout
	}

	if unhealthyThreshold < 1 || healthyThreshold < 1 {
		return nil, ErrInvalidThreshold
	}

	return &Checker{
		backends: slices.Clone(backends),
		interval: interval,
		timeout:  timeout,

		unhealthyThreshold: unhealthyThreshold,
		healthyThreshold:   healthyThreshold,
	}, nil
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
		probe := c.probe
		if c.probeFn != nil {
			probe = c.probeFn
		}
		err := probe(ctx, b)
		if err != nil {

			if ctx.Err() != nil {
				return
			}

			failures++
			successes = 0

			if failures >= c.unhealthyThreshold && b.Alive.Swap(false) {
				slog.Warn("Backend is down", "addr", b.Addr, "error", err)
			}

			return
		}
		failures = 0
		successes++

		if successes >= c.healthyThreshold && !b.Alive.Swap(true) {
			slog.Info("Backend is up", "addr", b.Addr)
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
