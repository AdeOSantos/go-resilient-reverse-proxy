// Package proxy is the request path: rate limit, pick a backend, check its
// breaker, forward.
package proxy

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"path"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/AdeOSantos/go-resilient-reverse-proxy/internal/breaker"
	"github.com/AdeOSantos/go-resilient-reverse-proxy/internal/config"
	"github.com/AdeOSantos/go-resilient-reverse-proxy/internal/health"
	"github.com/AdeOSantos/go-resilient-reverse-proxy/internal/metrics"
	"github.com/AdeOSantos/go-resilient-reverse-proxy/internal/ratelimit"
)

// StatusClientClosedRequest is the nginx convention for "the client hung up
// before we could answer". It never reaches the client and is only used for
// metrics and logs.
const StatusClientClosedRequest = 499

// Handler is the proxy's http.Handler.
//
// Everything that comes from the config file (routes, backends, breakers,
// the limiter) lives in an immutable snapshot behind an atomic.Pointer. A
// reload builds a new snapshot and swaps it in, so requests already running
// finish on the old one and new requests use the new one, without a lock.
type Handler struct {
	current   atomic.Pointer[snapshot]
	transport *http.Transport
	buffers   *bufferPool
	health    *http.Client
	metrics   *metrics.Metrics
	log       *slog.Logger
}

type snapshot struct {
	routes     []*route // longest prefix first
	limiter    *ratelimit.Limiter
	trustXFF   bool
	stopWorker context.CancelFunc
}

type route struct {
	prefix   string
	timeout  time.Duration
	backends []*Backend
	balancer Balancer
}

// New builds a Handler from cfg and starts its background workers (health
// checks and the rate limiter's reaper). Call Close to stop them.
func New(cfg *config.Config, m *metrics.Metrics, log *slog.Logger) (*Handler, error) {
	if m == nil {
		m = metrics.New()
	}
	if log == nil {
		log = slog.Default()
	}
	t := NewTransport()
	h := &Handler{
		transport: t,
		buffers:   newBufferPool(),
		health:    &http.Client{Transport: t},
		metrics:   m,
		log:       log,
	}
	s, err := h.build(cfg)
	if err != nil {
		return nil, err
	}
	h.current.Store(s)
	return h, nil
}

// Reload swaps in a new config. If cfg can't be built the old config stays
// active and the error is returned.
//
// Breakers, health state and rate limit counters start fresh on reload. That
// keeps the code simple, and the worst case is a few extra requests reaching
// a backend that was already ejected before the next probe catches it.
func (h *Handler) Reload(cfg *config.Config) error {
	s, err := h.build(cfg)
	if err != nil {
		h.metrics.ReloadFailures.Add(1)
		return err
	}
	old := h.current.Swap(s)
	old.stopWorker()
	h.metrics.Reloads.Add(1)
	return nil
}

// Close stops the background workers of the active snapshot and drops idle
// upstream connections.
func (h *Handler) Close() {
	if s := h.current.Load(); s != nil {
		s.stopWorker()
	}
	h.transport.CloseIdleConnections()
}

func (h *Handler) build(cfg *config.Config) (*snapshot, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	s := &snapshot{trustXFF: cfg.TrustForwardedFor, stopWorker: cancel}

	if rl := cfg.RateLimit; rl.RequestsPerSecond > 0 {
		s.limiter = ratelimit.New(rl.RequestsPerSecond, rl.Burst)
		go s.limiter.Run(ctx, rl.CleanupInterval.Duration)
	}

	for _, rc := range cfg.Routes {
		r := &route{prefix: rc.PathPrefix, timeout: rc.Timeout.Duration}
		switch rc.Balancer {
		case config.BalancerP2C:
			r.balancer = P2C{}
		default:
			r.balancer = &RoundRobin{}
		}
		for _, raw := range rc.Upstreams {
			b, err := h.newBackend(raw, rc, cfg.CircuitBreaker)
			if err != nil {
				cancel()
				return nil, err
			}
			r.backends = append(r.backends, b)
		}
		if rc.HealthCheckPath != "" {
			c := &health.Checker{
				Client:    h.health,
				Interval:  rc.HealthCheckInterval.Duration,
				Method:    rc.HealthCheckMethod,
				Threshold: rc.UnhealthyThreshold,
				Log:       h.log,
			}
			for _, b := range r.backends {
				go c.Watch(ctx, b)
			}
		}
		s.routes = append(s.routes, r)
	}

	sort.SliceStable(s.routes, func(i, j int) bool {
		return len(s.routes[i].prefix) > len(s.routes[j].prefix)
	})
	return s, nil
}

func (h *Handler) newBackend(raw string, rc config.Route, bc config.CircuitBreaker) (*Backend, error) {
	target, err := url.Parse(raw)
	if err != nil {
		return nil, fmt.Errorf("upstream %q: %w", raw, err)
	}
	b := &Backend{URL: target}
	b.healthy.Store(true) // optimistic until the first probe says otherwise
	if rc.HealthCheckPath != "" {
		b.healthURL = target.JoinPath(rc.HealthCheckPath).String()
	}

	upstream := target.String()
	b.breaker = breaker.New(breaker.Settings{
		FailureThreshold:  bc.FailureThreshold,
		Cooldown:          bc.CooldownPeriod.Duration,
		HalfOpenMaxProbes: bc.HalfOpenMaxProbes,
		OnStateChange: func(from, to breaker.State) {
			switch to {
			case breaker.Open:
				h.metrics.BreakerOpened.Add(1)
			case breaker.HalfOpen:
				h.metrics.BreakerHalfOpen.Add(1)
			case breaker.Closed:
				h.metrics.BreakerClosed.Add(1)
			}
			h.log.Warn("circuit breaker state change", "upstream", upstream,
				"from", from.String(), "to", to.String())
		},
	})

	b.proxy = &httputil.ReverseProxy{
		Rewrite: func(pr *httputil.ProxyRequest) {
			// Rewrite strips incoming X-Forwarded-* headers. Put the
			// chain back if we were told to trust it, then append the
			// client we actually saw.
			if trusted, _ := pr.In.Context().Value(trustKey{}).(bool); trusted {
				if v := pr.In.Header.Values("X-Forwarded-For"); len(v) > 0 {
					pr.Out.Header["X-Forwarded-For"] = v
				}
			}
			pr.SetURL(target)
			pr.SetXForwarded()
		},
		Transport:    h.transport,
		BufferPool:   h.buffers,
		ErrorHandler: h.upstreamError(upstream),
		ErrorLog:     slog.NewLogLogger(h.log.Handler(), slog.LevelWarn),
	}
	return b, nil
}

type trustKey struct{}

// errRouteTimeout is set as the cause when a route's timeout fires, so the
// error handler can tell "upstream too slow" apart from "client gave up".
var errRouteTimeout = errors.New("route timeout")

// upstreamError turns transport failures into status codes. The default
// handler always answers 502, which would count a client hanging up as an
// upstream failure and could trip the breaker on a healthy backend.
func (h *Handler) upstreamError(upstream string) func(http.ResponseWriter, *http.Request, error) {
	return func(w http.ResponseWriter, r *http.Request, err error) {
		switch {
		case context.Cause(r.Context()) == errRouteTimeout:
			h.metrics.UpstreamErrors.Add(1)
			h.log.Warn("upstream timed out", "upstream", upstream, "path", r.URL.Path)
			http.Error(w, "upstream timed out", http.StatusGatewayTimeout)
		case r.Context().Err() != nil:
			// The context ended but not because of our timeout, so the
			// client went away (disconnected or hit its own deadline).
			h.metrics.ClientCanceled.Add(1)
			w.WriteHeader(StatusClientClosedRequest)
		default:
			h.metrics.UpstreamErrors.Add(1)
			h.log.Warn("upstream request failed", "upstream", upstream, "path", r.URL.Path, "err", err)
			http.Error(w, "bad gateway", http.StatusBadGateway)
		}
	}
}

func (s *snapshot) match(path string) *route {
	for _, r := range s.routes {
		if pathHasPrefix(path, r.prefix) {
			return r
		}
	}
	return nil
}

// isCleanPath reports whether p is absolute and already in canonical form: no
// "." or ".." segments and no doubled slashes. It looks at the decoded path,
// so percent-encoded variants like %2e%2e and ..%2f are caught as well.
func isCleanPath(p string) bool {
	if p == "" || p[0] != '/' {
		return false
	}
	c := path.Clean(p)
	if c != "/" && strings.HasSuffix(p, "/") {
		c += "/" // Clean drops a trailing slash, which is harmless
	}
	return c == p
}

// pathHasPrefix matches on whole path segments, so /api matches /api and
// /api/users but not /apiary.
func pathHasPrefix(path, prefix string) bool {
	if !strings.HasPrefix(path, prefix) {
		return false
	}
	return len(path) == len(prefix) ||
		strings.HasSuffix(prefix, "/") ||
		path[len(prefix)] == '/'
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.metrics.InFlight.Add(1)
	defer h.metrics.InFlight.Add(-1)

	rec := &statusRecorder{ResponseWriter: w}
	defer func() { h.metrics.ObserveStatus(rec.status()) }()

	s := h.current.Load()

	// 1. Rate limit.
	if s.limiter != nil {
		d := s.limiter.Allow(ratelimit.ClientIP(r, s.trustXFF))
		hdr := rec.Header()
		hdr.Set("X-RateLimit-Limit", strconv.Itoa(d.Limit))
		hdr.Set("X-RateLimit-Remaining", strconv.Itoa(d.Remaining))
		if !d.Allowed {
			h.metrics.RateLimited.Add(1)
			secs := int((d.RetryAfter + time.Second - 1) / time.Second)
			hdr.Set("Retry-After", strconv.Itoa(max(secs, 1)))
			http.Error(rec, "too many requests", http.StatusTooManyRequests)
			return
		}
	}

	// 2. Route and pick a backend. Only canonical paths get routed:
	//    net/http doesn't clean paths for a custom handler, so without this
	//    "/public/../admin" (or "/public/%2e%2e/admin") would match the
	//    /public route and the upstream would resolve it to /admin.
	if !isCleanPath(r.URL.Path) {
		http.Error(rec, "bad request path", http.StatusBadRequest)
		return
	}
	rt := s.match(r.URL.Path)
	if rt == nil {
		http.Error(rec, "no route", http.StatusNotFound)
		return
	}
	b := rt.balancer.Pick(rt.backends)
	if b == nil {
		h.metrics.NoUpstream.Add(1)
		http.Error(rec, "no healthy upstream", http.StatusServiceUnavailable)
		return
	}

	// 3. Circuit breaker. Pick already skipped open breakers, but a
	//    half-open one may have used up its probes in the meantime.
	ticket, ok := b.breaker.Allow()
	if !ok {
		h.metrics.BreakerRejected.Add(1)
		http.Error(rec, "upstream unavailable", http.StatusServiceUnavailable)
		return
	}

	// 4. Forward.
	b.inFlight.Add(1)
	var ctx context.Context
	var cancel context.CancelFunc
	if isUpgrade(r) {
		// A WebSocket lives far longer than any sensible request timeout,
		// and ReverseProxy tears the tunnel down when the context ends. The
		// handshake is still bounded by the transport's
		// ResponseHeaderTimeout.
		ctx, cancel = context.WithCancel(r.Context())
	} else {
		ctx, cancel = context.WithTimeoutCause(r.Context(), rt.timeout, errRouteTimeout)
	}
	if s.trustXFF {
		ctx = context.WithValue(ctx, trustKey{}, true)
	}
	b.proxy.ServeHTTP(rec, r.WithContext(ctx))
	cancel()
	b.inFlight.Add(-1)

	// A client that hung up tells us nothing about the backend, so it
	// counts as a success rather than letting impatient clients trip the
	// breaker. Every admitted request has to report, or a half-open probe
	// slot would leak.
	code := rec.status()
	b.breaker.Report(ticket, code < 500 || code == StatusClientClosedRequest)
}

func isUpgrade(r *http.Request) bool {
	return r.Header.Get("Upgrade") != "" &&
		httpHeaderHasToken(r.Header.Values("Connection"), "upgrade")
}

func httpHeaderHasToken(values []string, token string) bool {
	for _, v := range values {
		for _, part := range strings.Split(v, ",") {
			if strings.EqualFold(strings.TrimSpace(part), token) {
				return true
			}
		}
	}
	return false
}

// UpstreamStatus describes one backend, for the admin endpoint.
type UpstreamStatus struct {
	Route    string `json:"route"`
	URL      string `json:"url"`
	Healthy  bool   `json:"healthy"`
	Breaker  string `json:"breaker"`
	InFlight int64  `json:"in_flight"`
}

// Upstreams reports the state of every backend in the active config.
func (h *Handler) Upstreams() []UpstreamStatus {
	s := h.current.Load()
	var out []UpstreamStatus
	for _, r := range s.routes {
		for _, b := range r.backends {
			out = append(out, UpstreamStatus{
				Route:    r.prefix,
				URL:      b.URL.String(),
				Healthy:  b.Healthy(),
				Breaker:  b.breaker.State().String(),
				InFlight: b.InFlight(),
			})
		}
	}
	return out
}

// statusRecorder remembers the status code written to the client.
type statusRecorder struct {
	http.ResponseWriter
	code int
}

func (r *statusRecorder) WriteHeader(code int) {
	// 1xx responses (100 Continue, 103 Early Hints) can come before the
	// real one, so they don't count as the final status.
	if r.code == 0 && code >= 200 {
		r.code = code
	}
	// 499 is ours, the client is already gone.
	if code == StatusClientClosedRequest {
		return
	}
	r.ResponseWriter.WriteHeader(code)
}

func (r *statusRecorder) Write(p []byte) (int, error) {
	if r.code == 0 {
		r.code = http.StatusOK
	}
	return r.ResponseWriter.Write(p)
}

func (r *statusRecorder) status() int {
	if r.code == 0 {
		return http.StatusOK
	}
	return r.code
}

// Hijack is used by ReverseProxy when it switches protocols (WebSockets).
// It writes the 101 straight onto the raw connection without calling
// WriteHeader, so the status is recorded here instead.
func (r *statusRecorder) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	conn, brw, err := http.NewResponseController(r.ResponseWriter).Hijack()
	if err == nil && r.code == 0 {
		r.code = http.StatusSwitchingProtocols
	}
	return conn, brw, err
}

// Unwrap lets http.ResponseController (used by ReverseProxy for flushing)
// reach the real ResponseWriter.
func (r *statusRecorder) Unwrap() http.ResponseWriter {
	return r.ResponseWriter
}
