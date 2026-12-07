// Package metrics keeps the proxy's counters. Everything is a plain atomic,
// so recording a request never takes a lock.
package metrics

import (
	"encoding/json"
	"net"
	"net/http"
	"sync/atomic"
	"time"
)

// Metrics is safe for concurrent use. The zero value is ready to go.
type Metrics struct {
	start time.Time

	Requests  atomic.Uint64
	Status1xx atomic.Uint64
	Status2xx atomic.Uint64
	Status3xx atomic.Uint64
	Status4xx atomic.Uint64
	Status5xx atomic.Uint64

	ActiveConns atomic.Int64
	InFlight    atomic.Int64

	RateLimited     atomic.Uint64
	BreakerRejected atomic.Uint64
	NoUpstream      atomic.Uint64
	UpstreamErrors  atomic.Uint64
	ClientCanceled  atomic.Uint64

	BreakerOpened   atomic.Uint64
	BreakerHalfOpen atomic.Uint64
	BreakerClosed   atomic.Uint64

	Reloads        atomic.Uint64
	ReloadFailures atomic.Uint64
}

// New returns a Metrics with its uptime clock started.
func New() *Metrics {
	return &Metrics{start: time.Now()}
}

// ObserveStatus counts a finished request by status class.
func (m *Metrics) ObserveStatus(code int) {
	m.Requests.Add(1)
	switch {
	case code < 200:
		m.Status1xx.Add(1)
	case code < 300:
		m.Status2xx.Add(1)
	case code < 400:
		m.Status3xx.Add(1)
	case code < 500:
		m.Status4xx.Add(1)
	default:
		m.Status5xx.Add(1)
	}
}

// ConnState is meant to be plugged into http.Server.ConnState to track how
// many client connections are open.
func (m *Metrics) ConnState(_ net.Conn, s http.ConnState) {
	switch s {
	case http.StateNew:
		m.ActiveConns.Add(1)
	case http.StateHijacked, http.StateClosed:
		m.ActiveConns.Add(-1)
	}
}

// Snapshot is a point-in-time copy of the counters, shaped for JSON.
type Snapshot struct {
	UptimeSeconds int64 `json:"uptime_seconds"`

	Requests uint64            `json:"requests_total"`
	Status   map[string]uint64 `json:"responses_by_class"`

	ActiveConns int64 `json:"active_connections"`
	InFlight    int64 `json:"in_flight_requests"`

	RateLimited     uint64 `json:"rate_limited_total"`
	BreakerRejected uint64 `json:"breaker_rejected_total"`
	NoUpstream      uint64 `json:"no_healthy_upstream_total"`
	UpstreamErrors  uint64 `json:"upstream_errors_total"`
	ClientCanceled  uint64 `json:"client_canceled_total"`

	BreakerTransitions map[string]uint64 `json:"breaker_transitions"`

	Reloads        uint64 `json:"config_reloads_total"`
	ReloadFailures uint64 `json:"config_reload_failures_total"`
}

// Snapshot reads every counter. Counters are read one by one, so the
// snapshot is not a single atomic view, which is fine for monitoring.
func (m *Metrics) Snapshot() Snapshot {
	var uptime int64
	if !m.start.IsZero() {
		uptime = int64(time.Since(m.start).Seconds())
	}
	return Snapshot{
		UptimeSeconds: uptime,
		Requests:      m.Requests.Load(),
		Status: map[string]uint64{
			"1xx": m.Status1xx.Load(),
			"2xx": m.Status2xx.Load(),
			"3xx": m.Status3xx.Load(),
			"4xx": m.Status4xx.Load(),
			"5xx": m.Status5xx.Load(),
		},
		ActiveConns:     m.ActiveConns.Load(),
		InFlight:        m.InFlight.Load(),
		RateLimited:     m.RateLimited.Load(),
		BreakerRejected: m.BreakerRejected.Load(),
		NoUpstream:      m.NoUpstream.Load(),
		UpstreamErrors:  m.UpstreamErrors.Load(),
		ClientCanceled:  m.ClientCanceled.Load(),
		BreakerTransitions: map[string]uint64{
			"opened":    m.BreakerOpened.Load(),
			"half_open": m.BreakerHalfOpen.Load(),
			"closed":    m.BreakerClosed.Load(),
		},
		Reloads:        m.Reloads.Load(),
		ReloadFailures: m.ReloadFailures.Load(),
	}
}

// Handler serves the snapshot as JSON.
func (m *Metrics) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		_ = enc.Encode(m.Snapshot())
	})
}
