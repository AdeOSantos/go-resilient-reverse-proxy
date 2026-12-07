package proxy

import (
	"testing"

	"github.com/AdeOSantos/go-resilient-reverse-proxy/internal/breaker"
)

func testBackends(n int) []*Backend {
	out := make([]*Backend, n)
	for i := range out {
		b := &Backend{breaker: breaker.New(breaker.Settings{FailureThreshold: 1})}
		b.healthy.Store(true)
		out[i] = b
	}
	return out
}

func TestRoundRobinCyclesEvenly(t *testing.T) {
	bs := testBackends(3)
	rr := &RoundRobin{}
	counts := map[*Backend]int{}
	for i := 0; i < 300; i++ {
		counts[rr.Pick(bs)]++
	}
	for i, b := range bs {
		if counts[b] != 100 {
			t.Errorf("backend %d got %d picks, want 100", i, counts[b])
		}
	}
}

func TestRoundRobinSkipsUnavailable(t *testing.T) {
	bs := testBackends(3)
	bs[1].SetHealthy(false)
	// Trip backend 2's breaker.
	tk, _ := bs[2].breaker.Allow()
	bs[2].breaker.Report(tk, false)

	rr := &RoundRobin{}
	for i := 0; i < 10; i++ {
		if got := rr.Pick(bs); got != bs[0] {
			t.Fatal("picked an unhealthy or open backend")
		}
	}

	bs[0].SetHealthy(false)
	if rr.Pick(bs) != nil {
		t.Fatal("expected nil when nothing is available")
	}
	if rr.Pick(nil) != nil {
		t.Fatal("expected nil for an empty pool")
	}
}

func TestP2CPrefersLessLoaded(t *testing.T) {
	bs := testBackends(2)
	bs[0].inFlight.Store(50)
	bs[1].inFlight.Store(1)
	for i := 0; i < 100; i++ {
		if (P2C{}).Pick(bs) != bs[1] {
			t.Fatal("P2C picked the busier backend")
		}
	}
}

func TestP2CSpreadsLoadAndSkipsUnavailable(t *testing.T) {
	bs := testBackends(4)
	bs[3].SetHealthy(false)
	counts := map[*Backend]int{}
	for i := 0; i < 3000; i++ {
		b := (P2C{}).Pick(bs)
		if b == nil || b == bs[3] {
			t.Fatal("picked nothing or the unhealthy backend")
		}
		counts[b]++
	}
	for i := 0; i < 3; i++ {
		if counts[bs[i]] < 500 {
			t.Errorf("backend %d only got %d of 3000 picks", i, counts[bs[i]])
		}
	}

	for _, b := range bs {
		b.SetHealthy(false)
	}
	if (P2C{}).Pick(bs) != nil {
		t.Fatal("expected nil when nothing is available")
	}
	one := testBackends(1)
	if (P2C{}).Pick(one) != one[0] {
		t.Fatal("single backend not picked")
	}
}

func TestBufferPool(t *testing.T) {
	p := newBufferPool()
	b := p.Get()
	if len(b) != bufferSize {
		t.Fatalf("len = %d", len(b))
	}
	p.Put(b)
	p.Put(make([]byte, 10)) // foreign buffer must be ignored, not panic

	allocs := testing.AllocsPerRun(100, func() {
		p.Put(p.Get())
	})
	if allocs > 0 {
		t.Fatalf("Get/Put allocated %.1f times per run", allocs)
	}
}
