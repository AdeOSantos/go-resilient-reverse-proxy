package breaker

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeClock is safe to advance while other goroutines read it.
type fakeClock struct{ ns atomic.Int64 }

func newClock() *fakeClock {
	c := &fakeClock{}
	c.ns.Store(time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).UnixNano())
	return c
}

func (c *fakeClock) Now() time.Time          { return time.Unix(0, c.ns.Load()) }
func (c *fakeClock) Advance(d time.Duration) { c.ns.Add(int64(d)) }

func newTestBreaker(clk *fakeClock, threshold, probes int) *Breaker {
	return New(Settings{
		FailureThreshold:  threshold,
		Cooldown:          10 * time.Second,
		HalfOpenMaxProbes: probes,
		Now:               clk.Now,
	})
}

func fail(t *testing.T, b *Breaker) {
	t.Helper()
	tk, ok := b.Allow()
	if !ok {
		t.Fatal("request unexpectedly rejected")
	}
	b.Report(tk, false)
}

func succeed(t *testing.T, b *Breaker) {
	t.Helper()
	tk, ok := b.Allow()
	if !ok {
		t.Fatal("request unexpectedly rejected")
	}
	b.Report(tk, true)
}

func TestTripsAfterConsecutiveFailures(t *testing.T) {
	b := newTestBreaker(newClock(), 3, 1)

	fail(t, b)
	fail(t, b)
	if b.State() != Closed {
		t.Fatalf("state = %v after 2 failures, want closed", b.State())
	}
	fail(t, b)
	if b.State() != Open {
		t.Fatalf("state = %v after 3 failures, want open", b.State())
	}
	if _, ok := b.Allow(); ok {
		t.Fatal("open breaker let a request through")
	}
}

func TestSuccessResetsFailureRun(t *testing.T) {
	b := newTestBreaker(newClock(), 3, 1)

	fail(t, b)
	fail(t, b)
	succeed(t, b)
	fail(t, b)
	fail(t, b)
	if b.State() != Closed {
		t.Fatalf("failures were not consecutive, breaker should still be closed (got %v)", b.State())
	}
}

func TestHalfOpenClosesAfterSuccessfulProbes(t *testing.T) {
	clk := newClock()
	b := newTestBreaker(clk, 1, 2)
	fail(t, b)

	clk.Advance(9 * time.Second)
	if _, ok := b.Allow(); ok {
		t.Fatal("allowed before cooldown finished")
	}
	if b.Ready() {
		t.Fatal("Ready() should be false during cooldown")
	}

	clk.Advance(time.Second)
	if !b.Ready() {
		t.Fatal("Ready() should be true once cooldown is over")
	}
	t1, ok1 := b.Allow()
	t2, ok2 := b.Allow()
	_, ok3 := b.Allow()
	if !ok1 || !ok2 {
		t.Fatal("expected two probes to be allowed")
	}
	if ok3 {
		t.Fatal("third probe should have been rejected")
	}
	if b.State() != HalfOpen {
		t.Fatalf("state = %v, want half-open", b.State())
	}

	b.Report(t1, true)
	if b.State() != HalfOpen {
		t.Fatal("closed after only one of two probes succeeded")
	}
	b.Report(t2, true)
	if b.State() != Closed {
		t.Fatalf("state = %v, want closed", b.State())
	}
	succeed(t, b)
}

func TestHalfOpenFailureReopens(t *testing.T) {
	clk := newClock()
	b := newTestBreaker(clk, 1, 2)
	fail(t, b)
	clk.Advance(10 * time.Second)

	tk, ok := b.Allow()
	if !ok {
		t.Fatal("probe rejected")
	}
	b.Report(tk, false)
	if b.State() != Open {
		t.Fatalf("state = %v, want open", b.State())
	}
	if _, ok := b.Allow(); ok {
		t.Fatal("cooldown should have restarted")
	}

	// And the next round starts with a fresh probe budget.
	clk.Advance(10 * time.Second)
	if _, ok := b.Allow(); !ok {
		t.Fatal("expected a probe in the second half-open round")
	}
}

func TestStaleProbeIsIgnored(t *testing.T) {
	clk := newClock()
	b := newTestBreaker(clk, 1, 1)
	fail(t, b)
	clk.Advance(10 * time.Second)

	stale, _ := b.Allow() // round 1 probe, never reported in time
	// Some other path trips the breaker again.
	b.Report(Ticket{state: HalfOpen, gen: stale.gen}, false)
	clk.Advance(10 * time.Second)
	fresh, ok := b.Allow() // round 2 probe
	if !ok {
		t.Fatal("round 2 probe rejected")
	}

	b.Report(stale, true) // late success from round 1
	if b.State() != HalfOpen {
		t.Fatalf("stale probe changed state to %v", b.State())
	}
	b.Report(fresh, true)
	if b.State() != Closed {
		t.Fatalf("state = %v, want closed", b.State())
	}
}

func TestStateChangeCallback(t *testing.T) {
	clk := newClock()
	var got []string
	b := New(Settings{
		FailureThreshold:  1,
		Cooldown:          time.Second,
		HalfOpenMaxProbes: 1,
		Now:               clk.Now,
		OnStateChange: func(from, to State) {
			got = append(got, from.String()+"->"+to.String())
		},
	})
	fail(t, b)
	clk.Advance(time.Second)
	succeed(t, b)

	want := []string{"closed->open", "open->half-open", "half-open->closed"}
	if len(got) != len(want) {
		t.Fatalf("transitions = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("transitions = %v, want %v", got, want)
		}
	}
}

// TestConcurrentHalfOpenProbeLimit hammers a half-open breaker from many
// goroutines and checks that no more than the probe budget gets through.
// Run with -race.
func TestConcurrentHalfOpenProbeLimit(t *testing.T) {
	clk := newClock()
	const maxProbes = 3
	b := newTestBreaker(clk, 1, maxProbes)
	fail(t, b)
	clk.Advance(10 * time.Second)

	var admitted atomic.Int32
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if _, ok := b.Allow(); ok {
				admitted.Add(1)
			}
		}()
	}
	close(start)
	wg.Wait()

	if n := admitted.Load(); n != maxProbes {
		t.Fatalf("admitted %d probes, want exactly %d", n, maxProbes)
	}
}

// TestConcurrentMixedTraffic is mostly here for the race detector: lots of
// goroutines allowing and reporting while the clock moves.
func TestConcurrentMixedTraffic(t *testing.T) {
	clk := newClock()
	transitions := atomic.Int32{}
	b := New(Settings{
		FailureThreshold:  5,
		Cooldown:          time.Millisecond,
		HalfOpenMaxProbes: 2,
		Now:               clk.Now,
		OnStateChange:     func(State, State) { transitions.Add(1) },
	})

	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 2000; i++ {
				if i%50 == 0 {
					clk.Advance(time.Millisecond)
				}
				tk, ok := b.Allow()
				if !ok {
					continue
				}
				// Alternate bursts of failures and successes so the breaker
				// actually trips and recovers.
				b.Report(tk, ((i+g)/20)%2 == 0)
			}
		}(g)
	}
	wg.Wait()

	s := b.State()
	if s != Closed && s != Open && s != HalfOpen {
		t.Fatalf("invalid state %d", s)
	}
	if transitions.Load() == 0 {
		t.Fatal("expected the breaker to change state at least once")
	}
}

func BenchmarkCircuitBreaker(b *testing.B) {
	br := New(Settings{FailureThreshold: 5, Cooldown: time.Second, HalfOpenMaxProbes: 1})
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			tk, ok := br.Allow()
			if ok {
				br.Report(tk, true)
			}
		}
	})
}
