// Package ratelimit is a per-client sliding-window rate limiter.
//
// Clients are spread across shards by an FNV-1a hash of their key. Each
// client gets a bucket whose whole state (window index, previous window count,
// current window count) is packed into one uint64, so admitting a request is a
// single compare-and-swap with no mutex anywhere.
package ratelimit

import (
	"context"
	"math"
	"net"
	"net/http"
	"net/netip"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	numShards = 64

	countBits = 20
	countMask = 1<<countBits - 1
	idxBits   = 64 - 2*countBits
	idxMask   = 1<<idxBits - 1

	// MaxLimit is the biggest burst a bucket can count in one window.
	MaxLimit = countMask
)

// Decision is the result of a single Allow call.
type Decision struct {
	Allowed    bool
	Limit      int
	Remaining  int
	RetryAfter time.Duration // only set when Allowed is false
}

// Limiter enforces a sustained rate with room for short bursts.
//
// It works in windows of burst/rate seconds and allows up to burst requests
// per window. A limit of rate=100, burst=200 uses 2s windows of 200 requests,
// which averages out to 100 req/s but lets a quiet client send a quick burst.
//
// To avoid the classic fixed-window problem, where a client sends a full burst
// at the end of one window and another at the start of the next, the count
// from the previous window is carried over, weighted by how much of it still
// overlaps the sliding window.
type Limiter struct {
	limit  int
	window int64 // nanoseconds
	now    func() int64
	shards [numShards]shard
}

type shard struct {
	m sync.Map // string -> *bucket
}

type bucket struct {
	state    atomic.Uint64 // idx | prev | curr
	lastSeen atomic.Int64
}

// Option tweaks a Limiter.
type Option func(*Limiter)

// WithClock replaces time.Now, for tests. The function returns unix nanos.
func WithClock(now func() int64) Option {
	return func(l *Limiter) { l.now = now }
}

// New builds a limiter allowing rate requests per second on average and up to
// burst in one go. burst is raised to rate if it is smaller, and capped at
// MaxLimit.
func New(rate, burst int, opts ...Option) *Limiter {
	if rate < 1 {
		rate = 1
	}
	if burst < rate {
		burst = rate
	}
	if burst > MaxLimit {
		burst = MaxLimit
	}
	l := &Limiter{
		limit:  burst,
		window: int64(time.Second) * int64(burst) / int64(rate),
		now:    func() int64 { return time.Now().UnixNano() },
	}
	for _, o := range opts {
		o(l)
	}
	return l
}

// Limit returns the per-window request limit.
func (l *Limiter) Limit() int { return l.limit }

// Window returns the window length.
func (l *Limiter) Window() time.Duration { return time.Duration(l.window) }

// Allow records a request for key and reports whether it fits the limit.
// Rejected requests are not counted.
func (l *Limiter) Allow(key string) Decision {
	now := l.now()
	b := l.bucket(key, now)

	idx := uint64(now/l.window) & idxMask
	elapsed := now % l.window
	weight := float64(l.window-elapsed) / float64(l.window)

	for {
		old := b.state.Load()
		sIdx, prev, curr := unpack(old)
		if sIdx != idx {
			if (sIdx+1)&idxMask == idx {
				prev = curr
			} else {
				prev = 0 // idle for more than a whole window
			}
			curr = 0
		}

		estimate := float64(prev)*weight + float64(curr)
		if estimate+1 > float64(l.limit) {
			return Decision{
				Limit:      l.limit,
				RetryAfter: l.retryAfter(prev, curr, elapsed),
			}
		}
		if b.state.CompareAndSwap(old, pack(idx, prev, curr+1)) {
			remaining := l.limit - int(math.Ceil(estimate+1))
			if remaining < 0 {
				remaining = 0
			}
			return Decision{Allowed: true, Limit: l.limit, Remaining: remaining}
		}
	}
}

// retryAfter estimates how long until one more request would fit.
func (l *Limiter) retryAfter(prev, curr uint64, elapsed int64) time.Duration {
	w := float64(l.window)
	lim := float64(l.limit)

	if float64(curr)+1 <= lim {
		// Room exists once enough of the previous window has slid out.
		// Solve prev*(1-f) + curr + 1 <= limit for f.
		f := 1 - (lim-float64(curr)-1)/float64(prev)
		return roundUpMs(time.Duration(f*w) - time.Duration(elapsed))
	}

	// The current window is full. In the next one, this window becomes
	// "prev" and has to decay until curr*(1-f) + 1 <= limit.
	f := 1 - (lim-1)/float64(curr)
	if f < 0 {
		f = 0
	}
	return roundUpMs(time.Duration(l.window-elapsed) + time.Duration(f*w))
}

// roundUpMs rounds d up to a whole millisecond plus one ms of slack. The float math
// above can land a hair early, and telling a client to come back a nanosecond
// too soon just earns it another 429.
func roundUpMs(d time.Duration) time.Duration {
	ms := (d + 2*time.Millisecond - 1) / time.Millisecond
	return ms * time.Millisecond
}

func (l *Limiter) bucket(key string, now int64) *bucket {
	s := &l.shards[fnv1a(key)%numShards]

	v, ok := s.m.Load(key)
	if !ok {
		nb := &bucket{}
		nb.state.Store(pack(uint64(now/l.window)&idxMask, 0, 0))
		nb.lastSeen.Store(now)
		v, _ = s.m.LoadOrStore(key, nb)
	}
	b := v.(*bucket)

	// Writing lastSeen on every request would make all goroutines hitting
	// the same client fight over one cache line. Once a second is plenty
	// for the reaper.
	if now-b.lastSeen.Load() > int64(time.Second) {
		b.lastSeen.Store(now)
	}
	return b
}

// Sweep removes buckets that have been idle for at least two windows. At that
// point their state no longer affects any decision, so dropping them is safe.
// It returns how many buckets were removed.
func (l *Limiter) Sweep() int {
	cutoff := l.now() - 2*l.window - int64(time.Second)
	removed := 0
	for i := range l.shards {
		m := &l.shards[i].m
		m.Range(func(k, v any) bool {
			if v.(*bucket).lastSeen.Load() < cutoff {
				m.Delete(k)
				removed++
			}
			return true
		})
	}
	return removed
}

// Run sweeps idle buckets every interval until ctx is cancelled. This is what
// keeps memory bounded when lots of different clients show up.
func (l *Limiter) Run(ctx context.Context, interval time.Duration) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			l.Sweep()
		}
	}
}

// Len counts the buckets currently held. It walks every shard, so it is meant
// for tests and metrics rather than the request path.
func (l *Limiter) Len() int {
	n := 0
	for i := range l.shards {
		l.shards[i].m.Range(func(_, _ any) bool {
			n++
			return true
		})
	}
	return n
}

func pack(idx, prev, curr uint64) uint64 {
	if prev > countMask {
		prev = countMask
	}
	if curr > countMask {
		curr = countMask
	}
	return idx<<(2*countBits) | prev<<countBits | curr
}

func unpack(s uint64) (idx, prev, curr uint64) {
	return s >> (2 * countBits), (s >> countBits) & countMask, s & countMask
}

func fnv1a(s string) uint32 {
	const (
		offset = 2166136261
		prime  = 16777619
	)
	h := uint32(offset)
	for i := 0; i < len(s); i++ {
		h ^= uint32(s[i])
		h *= prime
	}
	return h
}

// ClientIP picks the key to rate limit a request by.
//
// By default that's the TCP peer address. With trustForwarded set it uses the
// last address in X-Forwarded-For instead: the one our own load balancer
// appended. Everything to the left of it was sent by the client and can be
// anything, so using the first entry would let a client pick a fresh key for
// every request and walk straight past the limiter. This assumes exactly one
// trusted proxy hop in front of us.
//
// IPv6 clients are keyed by their /64. A single host usually gets a whole
// /64, so keying on the full address would let it rotate through billions of
// addresses, dodging the limit and filling memory with buckets.
func ClientIP(r *http.Request, trustForwarded bool) string {
	if trustForwarded {
		if v := r.Header.Values("X-Forwarded-For"); len(v) > 0 {
			last := v[len(v)-1]
			if i := strings.LastIndexByte(last, ','); i >= 0 {
				last = last[i+1:]
			}
			if key, ok := ipKey(strings.TrimSpace(last)); ok {
				return key
			}
		}
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		host = r.RemoteAddr
	}
	if key, ok := ipKey(host); ok {
		return key
	}
	return host
}

func ipKey(s string) (string, bool) {
	addr, err := netip.ParseAddr(s)
	if err != nil {
		return "", false
	}
	addr = addr.Unmap() // ::ffff:1.2.3.4 is just 1.2.3.4
	if addr.Is4() {
		return addr.String(), true
	}
	prefix, err := addr.WithZone("").Prefix(64)
	if err != nil {
		return "", false
	}
	return prefix.String(), true
}
