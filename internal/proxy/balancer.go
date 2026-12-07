package proxy

import (
	"math/rand/v2"
	"net/http/httputil"
	"net/url"
	"sync/atomic"

	"github.com/AdeOSantos/go-resilient-reverse-proxy/internal/breaker"
)

// Backend is one upstream instance.
type Backend struct {
	URL       *url.URL
	healthURL string

	healthy  atomic.Bool
	inFlight atomic.Int64
	breaker  *breaker.Breaker
	proxy    *httputil.ReverseProxy
}

// HealthURL, Healthy and SetHealthy let the health checker drive the backend.
func (b *Backend) HealthURL() string         { return b.healthURL }
func (b *Backend) Healthy() bool             { return b.healthy.Load() }
func (b *Backend) SetHealthy(v bool)         { b.healthy.Store(v) }
func (b *Backend) InFlight() int64           { return b.inFlight.Load() }
func (b *Backend) Breaker() *breaker.Breaker { return b.breaker }

// Available means the backend passed its last health checks and its circuit
// breaker would let a request through. This is where passive health checking
// happens: a backend that fails on live traffic trips its breaker and drops
// out of rotation without waiting for the next active probe.
func (b *Backend) Available() bool {
	return b.healthy.Load() && b.breaker.Ready()
}

// Balancer picks a backend for a request. It returns nil when none is
// available.
type Balancer interface {
	Pick(backends []*Backend) *Backend
}

// RoundRobin cycles through available backends using one atomic counter.
type RoundRobin struct {
	next atomic.Uint64
}

func (rr *RoundRobin) Pick(backends []*Backend) *Backend {
	n := uint64(len(backends))
	if n == 0 {
		return nil
	}
	start := rr.next.Add(1)
	for i := uint64(0); i < n; i++ {
		if b := backends[(start+i)%n]; b.Available() {
			return b
		}
	}
	return nil
}

// P2C is "power of two choices": pick two backends at random and use the one
// with fewer requests in flight. It needs no shared state at all and handles
// a slow backend much better than round-robin, because the slow one keeps
// more requests in flight and loses most comparisons.
type P2C struct{}

func (P2C) Pick(backends []*Backend) *Backend {
	n := len(backends)
	switch n {
	case 0:
		return nil
	case 1:
		if backends[0].Available() {
			return backends[0]
		}
		return nil
	}

	i := rand.IntN(n)
	j := rand.IntN(n - 1)
	if j >= i {
		j++ // distinct from i
	}
	a, b := backends[i], backends[j]
	aok, bok := a.Available(), b.Available()
	switch {
	case aok && bok:
		if b.inFlight.Load() < a.inFlight.Load() {
			return b
		}
		return a
	case aok:
		return a
	case bok:
		return b
	}

	// Both picks were down. Scan from a random spot so we don't always
	// pile onto the first healthy backend in the list.
	off := rand.IntN(n)
	for k := 0; k < n; k++ {
		if c := backends[(off+k)%n]; c.Available() {
			return c
		}
	}
	return nil
}
