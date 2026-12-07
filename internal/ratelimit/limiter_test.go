package ratelimit

import (
	"context"
	"fmt"
	"net/http/httptest"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type clock struct{ ns atomic.Int64 }

func newClock() *clock {
	c := &clock{}
	// Start exactly on a window boundary so tests are easy to reason about.
	c.ns.Store(time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).UnixNano())
	return c
}

func (c *clock) now() int64              { return c.ns.Load() }
func (c *clock) advance(d time.Duration) { c.ns.Add(int64(d)) }

func allowN(l *Limiter, key string, n int) int {
	ok := 0
	for i := 0; i < n; i++ {
		if l.Allow(key).Allowed {
			ok++
		}
	}
	return ok
}

func TestWindowFromRateAndBurst(t *testing.T) {
	l := New(100, 200)
	if l.Limit() != 200 || l.Window() != 2*time.Second {
		t.Fatalf("limit=%d window=%v, want 200 / 2s", l.Limit(), l.Window())
	}
	l = New(50, 10) // burst below rate gets raised
	if l.Limit() != 50 || l.Window() != time.Second {
		t.Fatalf("limit=%d window=%v, want 50 / 1s", l.Limit(), l.Window())
	}
}

func TestAllowsUpToLimitThenRejects(t *testing.T) {
	clk := newClock()
	l := New(10, 10, WithClock(clk.now))

	for i := 0; i < 10; i++ {
		d := l.Allow("a")
		if !d.Allowed {
			t.Fatalf("request %d rejected", i)
		}
		if d.Remaining != 10-i-1 {
			t.Fatalf("request %d: remaining = %d, want %d", i, d.Remaining, 10-i-1)
		}
	}
	d := l.Allow("a")
	if d.Allowed {
		t.Fatal("11th request allowed")
	}
	if d.RetryAfter <= 0 {
		t.Fatalf("RetryAfter = %v, want > 0", d.RetryAfter)
	}
	if !l.Allow("b").Allowed {
		t.Fatal("a different client should have its own bucket")
	}
}

// The whole point of the sliding window: a full burst at the end of window N
// should still count against the start of window N+1.
func TestNoBurstAcrossWindowBoundary(t *testing.T) {
	clk := newClock()
	l := New(100, 100, WithClock(clk.now)) // 1s windows, 100 per window

	clk.advance(900 * time.Millisecond)
	if got := allowN(l, "c", 100); got != 100 {
		t.Fatalf("first burst: %d allowed", got)
	}

	clk.advance(200 * time.Millisecond) // 100ms into the next window
	// prev=100 weighted by 0.9 leaves room for ~10 more, not another 100.
	got := allowN(l, "c", 100)
	if got > 11 {
		t.Fatalf("allowed %d right after the boundary; a fixed window would allow 100", got)
	}
	if got == 0 {
		t.Fatal("expected a little room as the previous window slides out")
	}
}

func TestRecoversAfterWindowSlidesOut(t *testing.T) {
	clk := newClock()
	l := New(10, 10, WithClock(clk.now))
	allowN(l, "d", 10)

	d := l.Allow("d")
	if d.Allowed {
		t.Fatal("should be limited")
	}
	clk.advance(d.RetryAfter)
	if !l.Allow("d").Allowed {
		t.Fatalf("still limited after waiting RetryAfter (%v)", d.RetryAfter)
	}

	clk.advance(5 * time.Second) // long idle: both windows forgotten
	if got := allowN(l, "d", 10); got != 10 {
		t.Fatalf("after idling, allowed %d of 10", got)
	}
}

func TestRetryAfterIsNotTooEarly(t *testing.T) {
	clk := newClock()
	l := New(10, 10, WithClock(clk.now))
	clk.advance(500 * time.Millisecond)
	allowN(l, "e", 10)

	d := l.Allow("e")
	if d.Allowed {
		t.Fatal("should be limited")
	}
	clk.advance(d.RetryAfter - 50*time.Millisecond)
	if l.Allow("e").Allowed {
		t.Fatalf("allowed before RetryAfter (%v) had passed", d.RetryAfter)
	}
}

func TestSweepRemovesIdleBuckets(t *testing.T) {
	clk := newClock()
	l := New(10, 10, WithClock(clk.now))
	for i := 0; i < 1000; i++ {
		l.Allow("ip-" + strconv.Itoa(i))
	}
	if l.Len() != 1000 {
		t.Fatalf("Len = %d, want 1000", l.Len())
	}

	clk.advance(time.Second)
	if n := l.Sweep(); n != 0 {
		t.Fatalf("swept %d buckets that were still recent", n)
	}

	l.Allow("ip-1") // keep one alive
	clk.advance(10 * time.Second)
	l.Allow("ip-1")
	if n := l.Sweep(); n != 999 {
		t.Fatalf("swept %d, want 999", n)
	}
	if l.Len() != 1 {
		t.Fatalf("Len = %d, want 1", l.Len())
	}
}

func TestRunStopsWithContext(t *testing.T) {
	l := New(10, 10)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		l.Run(ctx, time.Millisecond)
		close(done)
	}()
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Run did not return after cancel")
	}
}

// Many goroutines hammering one client must never let more than the limit
// through in a window. Run with -race.
func TestConcurrentSingleClient(t *testing.T) {
	clk := newClock()
	l := New(500, 500, WithClock(clk.now))

	var allowed atomic.Int64
	var wg sync.WaitGroup
	for g := 0; g < 32; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				if l.Allow("shared").Allowed {
					allowed.Add(1)
				}
			}
		}()
	}
	wg.Wait()
	if got := allowed.Load(); got != 500 {
		t.Fatalf("allowed %d of 3200 attempts, want exactly 500", got)
	}
}

func TestConcurrentManyClients(t *testing.T) {
	l := New(1000, 1000)
	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 500; i++ {
				l.Allow(fmt.Sprintf("10.0.%d.%d", g, i%50))
			}
		}(g)
	}
	wg.Wait()
	if n := l.Len(); n != 16*50 {
		t.Fatalf("Len = %d, want %d", n, 16*50)
	}
}

// Simulates a flood of one-off client IPs and checks the reaper actually
// gives the memory back.
func TestNoLeakUnderIPFlood(t *testing.T) {
	if testing.Short() {
		t.Skip("allocates a lot")
	}
	clk := newClock()
	l := New(10, 10, WithClock(clk.now))

	heap := func() uint64 {
		runtime.GC()
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		return m.HeapAlloc
	}
	base := heap()

	for round := 0; round < 5; round++ {
		for i := 0; i < 50_000; i++ {
			l.Allow(fmt.Sprintf("%d.%d", round, i))
		}
		clk.advance(10 * time.Second)
		l.Sweep()
	}
	if n := l.Len(); n != 0 {
		t.Fatalf("%d buckets left after sweeping", n)
	}
	// 250k buckets would be tens of MB if nothing were freed.
	if grown := int64(heap()) - int64(base); grown > 8<<20 {
		t.Fatalf("heap grew by %d bytes after sweeping everything", grown)
	}
}

func TestClientIP(t *testing.T) {
	r := httptest.NewRequest("GET", "/", nil)
	r.RemoteAddr = "192.0.2.7:51234"
	// The client sent the first entry, our load balancer appended the last.
	r.Header.Set("X-Forwarded-For", "203.0.113.9, 198.51.100.4")

	if got := ClientIP(r, false); got != "192.0.2.7" {
		t.Errorf("untrusted: got %q, want the peer address", got)
	}
	if got := ClientIP(r, true); got != "198.51.100.4" {
		t.Errorf("trusted: got %q, want the entry our load balancer added", got)
	}

	// Several header lines: the last line holds what our proxy added.
	r.Header.Set("X-Forwarded-For", "1.1.1.1")
	r.Header.Add("X-Forwarded-For", "2.2.2.2, 198.51.100.4")
	if got := ClientIP(r, true); got != "198.51.100.4" {
		t.Errorf("multi-line XFF: got %q", got)
	}

	r.Header.Set("X-Forwarded-For", "not-an-ip")
	if got := ClientIP(r, true); got != "192.0.2.7" {
		t.Errorf("garbage XFF: got %q, want fallback to peer", got)
	}

	r.Header.Del("X-Forwarded-For")
	if got := ClientIP(r, true); got != "192.0.2.7" {
		t.Errorf("no XFF: got %q", got)
	}

	r.RemoteAddr = "[::ffff:192.0.2.9]:443"
	if got := ClientIP(r, false); got != "192.0.2.9" {
		t.Errorf("v4-mapped: got %q", got)
	}
}

// Rotating through addresses inside one /64 must not get a client new buckets.
func TestClientIPGroupsIPv6By64(t *testing.T) {
	keys := map[string]bool{}
	for _, a := range []string{"[2001:db8:1:2::1]:1", "[2001:db8:1:2:dead:beef:0:9]:1", "[2001:db8:1:2:ffff::]:1"} {
		r := httptest.NewRequest("GET", "/", nil)
		r.RemoteAddr = a
		keys[ClientIP(r, false)] = true
	}
	if len(keys) != 1 || !keys["2001:db8:1:2::/64"] {
		t.Fatalf("keys = %v, want one 2001:db8:1:2::/64 bucket", keys)
	}

	r := httptest.NewRequest("GET", "/", nil)
	r.RemoteAddr = "[2001:db8:1:3::1]:1"
	if ClientIP(r, false) == "2001:db8:1:2::/64" {
		t.Fatal("a different /64 shared the bucket")
	}
}

func TestPackRoundTrip(t *testing.T) {
	idx, prev, curr := uint64(idxMask), uint64(12345), uint64(countMask)
	gi, gp, gc := unpack(pack(idx, prev, curr))
	if gi != idx || gp != prev || gc != curr {
		t.Fatalf("got %d/%d/%d", gi, gp, gc)
	}
}

func BenchmarkRateLimiterAllow(b *testing.B) {
	l := New(1_000_000_000, MaxLimit)
	keys := make([]string, 1024)
	for i := range keys {
		keys[i] = fmt.Sprintf("10.1.%d.%d", i/256, i%256)
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			l.Allow(keys[i&1023])
			i++
		}
	})
}
