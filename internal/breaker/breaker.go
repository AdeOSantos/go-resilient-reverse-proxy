// Package breaker implements a three-state circuit breaker that never takes
// a lock. Every state change happens through a compare-and-swap, so on the
// hot path a request only pays for a couple of atomic loads.
package breaker

import (
	"sync/atomic"
	"time"
)

// State is the breaker's current position.
type State int32

const (
	Closed State = iota
	Open
	HalfOpen
)

func (s State) String() string {
	switch s {
	case Closed:
		return "closed"
	case Open:
		return "open"
	case HalfOpen:
		return "half-open"
	default:
		return "unknown"
	}
}

// Settings configure a Breaker.
type Settings struct {
	// FailureThreshold is how many consecutive failures trip the breaker.
	FailureThreshold int
	// Cooldown is how long the breaker stays open before letting probes through.
	Cooldown time.Duration
	// HalfOpenMaxProbes is how many requests are let through while half-open.
	// All of them have to succeed for the breaker to close again.
	HalfOpenMaxProbes int
	// OnStateChange, if set, is called after every transition. It runs on the
	// request goroutine, so keep it cheap.
	OnStateChange func(from, to State)
	// Now lets tests control time. Defaults to time.Now.
	Now func() time.Time
}

// Breaker guards a single upstream.
type Breaker struct {
	threshold int32
	cooldown  int64 // nanoseconds
	maxProbes int32
	onChange  func(from, to State)
	now       func() time.Time

	state    atomic.Int32
	failures atomic.Int32 // consecutive failures while closed
	openedAt atomic.Int64 // unix nanos of the last trip

	// Half-open bookkeeping. gen goes up every time we enter half-open, so a
	// slow probe from an earlier round can't count toward the current one.
	gen       atomic.Uint32
	probes    atomic.Int32
	successes atomic.Int32
}

// Ticket is handed out by Allow and has to be passed back to Report. It is a
// small value type, so admitting a request doesn't allocate.
type Ticket struct {
	state State
	gen   uint32
}

// New builds a Breaker. Zero values in s fall back to sensible defaults.
func New(s Settings) *Breaker {
	if s.FailureThreshold < 1 {
		s.FailureThreshold = 5
	}
	if s.Cooldown <= 0 {
		s.Cooldown = 10 * time.Second
	}
	if s.HalfOpenMaxProbes < 1 {
		s.HalfOpenMaxProbes = 1
	}
	if s.Now == nil {
		s.Now = time.Now
	}
	return &Breaker{
		threshold: int32(s.FailureThreshold),
		cooldown:  int64(s.Cooldown),
		maxProbes: int32(s.HalfOpenMaxProbes),
		onChange:  s.OnStateChange,
		now:       s.Now,
	}
}

// State returns the current state without changing anything.
func (b *Breaker) State() State {
	return State(b.state.Load())
}

// Ready reports whether Allow might admit a request right now. The balancer
// uses it to skip upstreams whose breaker is open, without moving the breaker
// into half-open as a side effect.
func (b *Breaker) Ready() bool {
	switch State(b.state.Load()) {
	case Closed:
		return true
	case Open:
		return b.cooledDown()
	default: // HalfOpen
		return b.probes.Load() < b.maxProbes
	}
}

// Allow decides whether a request may go through. When it returns true the
// caller must call Report with the ticket once the request has finished.
func (b *Breaker) Allow() (Ticket, bool) {
	for {
		switch s := State(b.state.Load()); s {
		case Closed:
			return Ticket{state: Closed}, true

		case Open:
			if !b.cooledDown() {
				return Ticket{}, false
			}
			// Probe counters were reset when we tripped, so whoever wins this
			// CAS just has to bump the generation. Losers loop around and see
			// half-open.
			if b.state.CompareAndSwap(int32(Open), int32(HalfOpen)) {
				b.gen.Add(1)
				b.notify(Open, HalfOpen)
			}

		case HalfOpen:
			gen := b.gen.Load()
			if b.probes.Add(1) > b.maxProbes {
				return Ticket{}, false
			}
			return Ticket{state: HalfOpen, gen: gen}, true
		}
	}
}

// Report records how an admitted request went.
func (b *Breaker) Report(t Ticket, success bool) {
	switch t.state {
	case Closed:
		if success {
			// Only consecutive failures count, so any success resets the run.
			// Load before Store to avoid dirtying the cache line on every
			// healthy request.
			if b.failures.Load() != 0 {
				b.failures.Store(0)
			}
			return
		}
		if b.failures.Add(1) >= b.threshold {
			b.trip(Closed)
		}

	case HalfOpen:
		if t.gen != b.gen.Load() {
			return // probe from an earlier half-open round
		}
		if !success {
			b.trip(HalfOpen)
			return
		}
		if b.successes.Add(1) >= b.maxProbes {
			b.failures.Store(0)
			if b.state.CompareAndSwap(int32(HalfOpen), int32(Closed)) {
				b.notify(HalfOpen, Closed)
			}
		}
	}
}

// trip moves the breaker to open. Counters are reset before the CAS so that
// by the time anyone can observe Open, the next half-open round starts clean.
func (b *Breaker) trip(from State) {
	// A late report from a request admitted before the last transition must
	// not reset the counters of a round that is already under way.
	if State(b.state.Load()) != from {
		return
	}
	b.probes.Store(0)
	b.successes.Store(0)
	b.openedAt.Store(b.now().UnixNano())
	if b.state.CompareAndSwap(int32(from), int32(Open)) {
		b.notify(from, Open)
	}
}

func (b *Breaker) cooledDown() bool {
	return b.now().UnixNano()-b.openedAt.Load() >= b.cooldown
}

func (b *Breaker) notify(from, to State) {
	if b.onChange != nil {
		b.onChange(from, to)
	}
}
