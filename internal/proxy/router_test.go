package proxy

import (
	"bufio"
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AdeOSantos/go-resilient-reverse-proxy/internal/config"
	"github.com/AdeOSantos/go-resilient-reverse-proxy/internal/metrics"
)

func quietLog() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// baseConfig returns a config with one route and no rate limiting.
func baseConfig(upstreams ...string) *config.Config {
	return &config.Config{
		RateLimit: config.RateLimit{CleanupInterval: config.Duration{Duration: time.Minute}},
		CircuitBreaker: config.CircuitBreaker{
			FailureThreshold:  3,
			CooldownPeriod:    config.Duration{Duration: time.Hour},
			HalfOpenMaxProbes: 1,
		},
		Routes: []config.Route{{
			PathPrefix: "/",
			Upstreams:  upstreams,
			Timeout:    config.Duration{Duration: 2 * time.Second},
			Balancer:   config.BalancerRoundRobin,
		}},
	}
}

func newHandler(t *testing.T, cfg *config.Config) (*Handler, *metrics.Metrics) {
	t.Helper()
	m := metrics.New()
	h, err := New(cfg, m, quietLog())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(h.Close)
	return h, m
}

func get(h http.Handler, path string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", path, nil))
	return rec
}

func TestForwardsRequest(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Upstream", "yes")
		io.WriteString(w, r.Method+" "+r.URL.RequestURI()+" xff="+r.Header.Get("X-Forwarded-For"))
	}))
	defer up.Close()

	h, m := newHandler(t, baseConfig(up.URL))
	rec := get(h, "/orders/42?x=1")

	if rec.Code != 200 {
		t.Fatalf("status %d: %s", rec.Code, rec.Body)
	}
	if rec.Header().Get("X-Upstream") != "yes" {
		t.Error("upstream response headers not copied")
	}
	// httptest.NewRequest uses 192.0.2.1 as the client address.
	if want := "GET /orders/42?x=1 xff=192.0.2.1"; rec.Body.String() != want {
		t.Errorf("body = %q, want %q", rec.Body, want)
	}
	if m.Status2xx.Load() != 1 {
		t.Error("2xx not counted")
	}
}

func TestForwardedForTrust(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, r.Header.Get("X-Forwarded-For"))
	}))
	defer up.Close()

	send := func(h http.Handler) string {
		req := httptest.NewRequest("GET", "/", nil)
		req.Header.Set("X-Forwarded-For", "203.0.113.5")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec.Body.String()
	}

	h, _ := newHandler(t, baseConfig(up.URL))
	if got := send(h); got != "192.0.2.1" {
		t.Errorf("untrusted: upstream saw XFF %q, spoofed value should be dropped", got)
	}

	cfg := baseConfig(up.URL)
	cfg.TrustForwardedFor = true
	h2, _ := newHandler(t, cfg)
	if got := send(h2); got != "203.0.113.5, 192.0.2.1" {
		t.Errorf("trusted: upstream saw XFF %q", got)
	}
}

func TestLongestPrefixWins(t *testing.T) {
	mk := func(name string) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			io.WriteString(w, name)
		}))
	}
	a, b := mk("a"), mk("b")
	defer a.Close()
	defer b.Close()

	cfg := baseConfig(a.URL)
	cfg.Routes[0].PathPrefix = "/api"
	cfg.Routes = append(cfg.Routes, config.Route{
		PathPrefix: "/api/v2",
		Upstreams:  []string{b.URL},
		Timeout:    config.Duration{Duration: time.Second},
		Balancer:   config.BalancerP2C,
	})
	h, _ := newHandler(t, cfg)

	cases := map[string]string{"/api/users": "a", "/api/v2/users": "b", "/api/v2": "b", "/api": "a"}
	for path, want := range cases {
		if got := get(h, path).Body.String(); got != want {
			t.Errorf("%s routed to %q, want %q", path, got, want)
		}
	}
	if code := get(h, "/apiary").Code; code != 404 {
		t.Errorf("/apiary: status %d, want 404 (prefix must match whole segments)", code)
	}
}

func TestRateLimitResponses(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {}))
	defer up.Close()

	cfg := baseConfig(up.URL)
	cfg.RateLimit.RequestsPerSecond = 2
	cfg.RateLimit.Burst = 2
	h, m := newHandler(t, cfg)

	for i := 0; i < 2; i++ {
		rec := get(h, "/")
		if rec.Code != 200 {
			t.Fatalf("request %d: status %d", i, rec.Code)
		}
		if rec.Header().Get("X-RateLimit-Limit") != "2" {
			t.Fatalf("X-RateLimit-Limit = %q", rec.Header().Get("X-RateLimit-Limit"))
		}
	}
	rec := get(h, "/")
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("status %d, want 429", rec.Code)
	}
	if rec.Header().Get("X-RateLimit-Remaining") != "0" {
		t.Errorf("X-RateLimit-Remaining = %q", rec.Header().Get("X-RateLimit-Remaining"))
	}
	if ra := rec.Header().Get("Retry-After"); ra == "" || ra == "0" {
		t.Errorf("Retry-After = %q", ra)
	}
	if m.RateLimited.Load() != 1 || m.Status4xx.Load() != 1 {
		t.Error("rate limit not counted")
	}
}

func TestBreakerOpensAndFailsFast(t *testing.T) {
	var hits atomic.Int32
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer up.Close()

	h, m := newHandler(t, baseConfig(up.URL))
	for i := 0; i < 3; i++ {
		if code := get(h, "/").Code; code != 500 {
			t.Fatalf("request %d: status %d, want the upstream's 500", i, code)
		}
	}
	for i := 0; i < 5; i++ {
		if code := get(h, "/").Code; code != 503 {
			t.Fatalf("status %d, want 503 once the breaker is open", code)
		}
	}
	if n := hits.Load(); n != 3 {
		t.Fatalf("upstream got %d requests, the open breaker should have stopped them at 3", n)
	}
	if m.BreakerOpened.Load() != 1 {
		t.Error("breaker trip not counted")
	}
	if st := h.Upstreams()[0].Breaker; st != "open" {
		t.Errorf("Upstreams() reports breaker %q", st)
	}
}

func TestPassiveEjectionShiftsTraffic(t *testing.T) {
	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
	}))
	defer bad.Close()
	good := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {}))
	defer good.Close()

	h, _ := newHandler(t, baseConfig(bad.URL, good.URL))
	// Round-robin alternates, so after a few requests the bad backend
	// has failed 3 times and its breaker opens.
	for i := 0; i < 6; i++ {
		get(h, "/")
	}
	for i := 0; i < 20; i++ {
		if code := get(h, "/").Code; code != 200 {
			t.Fatalf("request %d hit the ejected backend (status %d)", i, code)
		}
	}
}

func TestHalfOpenRecovery(t *testing.T) {
	var failing atomic.Bool
	failing.Store(true)
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if failing.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	defer up.Close()

	cfg := baseConfig(up.URL)
	cfg.CircuitBreaker.FailureThreshold = 1
	cfg.CircuitBreaker.CooldownPeriod.Duration = 50 * time.Millisecond
	h, _ := newHandler(t, cfg)

	get(h, "/")
	if code := get(h, "/").Code; code != 503 {
		t.Fatalf("status %d, want breaker fast-fail", code)
	}
	failing.Store(false)
	time.Sleep(60 * time.Millisecond)
	if code := get(h, "/").Code; code != 200 {
		t.Fatalf("probe status %d", code)
	}
	if st := h.Upstreams()[0].Breaker; st != "closed" {
		t.Fatalf("breaker %s after successful probe", st)
	}
}

func TestUpstreamDownGives502(t *testing.T) {
	up := httptest.NewServer(http.NotFoundHandler())
	url := up.URL
	up.Close()

	h, m := newHandler(t, baseConfig(url))
	if code := get(h, "/").Code; code != http.StatusBadGateway {
		t.Fatalf("status %d, want 502", code)
	}
	if m.UpstreamErrors.Load() != 1 {
		t.Error("upstream error not counted")
	}
}

func TestRouteTimeoutGives504(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(2 * time.Second):
		case <-r.Context().Done():
		}
	}))
	defer up.Close()

	cfg := baseConfig(up.URL)
	cfg.Routes[0].Timeout.Duration = 50 * time.Millisecond
	h, _ := newHandler(t, cfg)

	start := time.Now()
	if code := get(h, "/").Code; code != http.StatusGatewayTimeout {
		t.Fatalf("status %d, want 504", code)
	}
	if el := time.Since(start); el > time.Second {
		t.Fatalf("took %v, timeout was not enforced", el)
	}
}

func TestClientCancelDoesNotTripBreaker(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	defer up.Close()

	cfg := baseConfig(up.URL)
	cfg.CircuitBreaker.FailureThreshold = 1
	h, m := newHandler(t, cfg)

	for i := 0; i < 3; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		req := httptest.NewRequest("GET", "/", nil).WithContext(ctx)
		h.ServeHTTP(httptest.NewRecorder(), req)
		cancel()
	}
	if st := h.Upstreams()[0].Breaker; st != "closed" {
		t.Fatalf("breaker is %s after client cancellations", st)
	}
	if m.ClientCanceled.Load() != 3 {
		t.Fatalf("client_canceled = %d", m.ClientCanceled.Load())
	}
}

func TestActiveHealthCheckEjects(t *testing.T) {
	var healthy atomic.Bool
	healthy.Store(true)
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthz" && !healthy.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	defer up.Close()

	cfg := baseConfig(up.URL)
	cfg.Routes[0].HealthCheckPath = "/healthz"
	cfg.Routes[0].HealthCheckInterval.Duration = 10 * time.Millisecond
	cfg.Routes[0].HealthCheckMethod = "GET"
	cfg.Routes[0].UnhealthyThreshold = 1
	h, _ := newHandler(t, cfg)

	if code := get(h, "/").Code; code != 200 {
		t.Fatalf("status %d", code)
	}
	healthy.Store(false)
	waitFor(t, func() bool { return get(h, "/").Code == 503 })
	healthy.Store(true)
	waitFor(t, func() bool { return get(h, "/").Code == 200 })
}

func TestReloadSwapsRoutes(t *testing.T) {
	mk := func(name string) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			io.WriteString(w, name)
		}))
	}
	oldUp, newUp := mk("old"), mk("new")
	defer oldUp.Close()
	defer newUp.Close()

	h, m := newHandler(t, baseConfig(oldUp.URL))
	if got := get(h, "/").Body.String(); got != "old" {
		t.Fatalf("got %q", got)
	}
	if err := h.Reload(baseConfig(newUp.URL)); err != nil {
		t.Fatal(err)
	}
	if got := get(h, "/").Body.String(); got != "new" {
		t.Fatalf("after reload got %q", got)
	}

	bad := baseConfig()
	if err := h.Reload(bad); err == nil {
		t.Fatal("invalid config accepted")
	}
	if got := get(h, "/").Body.String(); got != "new" {
		t.Fatalf("failed reload changed routing: %q", got)
	}
	if m.Reloads.Load() != 1 || m.ReloadFailures.Load() != 1 {
		t.Errorf("reloads=%d failures=%d", m.Reloads.Load(), m.ReloadFailures.Load())
	}
}

// In-flight requests must finish on the old config while new ones use the new.
func TestReloadDuringTraffic(t *testing.T) {
	release := make(chan struct{})
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		<-release
		io.WriteString(w, "old")
	}))
	defer slow.Close()
	fast := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		io.WriteString(w, "new")
	}))
	defer fast.Close()

	h, _ := newHandler(t, baseConfig(slow.URL))

	var wg sync.WaitGroup
	results := make([]string, 10)
	for i := range results {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			results[i] = get(h, "/").Body.String()
		}(i)
	}
	waitFor(t, func() bool { return h.Upstreams()[0].InFlight == 10 })

	if err := h.Reload(baseConfig(fast.URL)); err != nil {
		t.Fatal(err)
	}
	if got := get(h, "/").Body.String(); got != "new" {
		t.Fatalf("new request got %q", got)
	}
	close(release)
	wg.Wait()
	for i, r := range results {
		if r != "old" {
			t.Fatalf("in-flight request %d got %q, want it to finish on the old upstream", i, r)
		}
	}
}

func TestStreamingIsFlushed(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, "data: one\n\n")
		w.(http.Flusher).Flush()
		time.Sleep(200 * time.Millisecond)
		io.WriteString(w, "data: two\n\n")
	}))
	defer up.Close()

	h, _ := newHandler(t, baseConfig(up.URL))
	front := httptest.NewServer(h)
	defer front.Close()

	resp, err := http.Get(front.URL + "/events")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	start := time.Now()
	buf := make([]byte, 64)
	n, err := resp.Body.Read(buf)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(buf[:n]), "one") {
		t.Fatalf("first read = %q", buf[:n])
	}
	if el := time.Since(start); el > 150*time.Millisecond {
		t.Fatalf("first event took %v, it was buffered instead of flushed", el)
	}
}

// Dot segments must not let a request escape its route's prefix. Sent over a
// raw connection because Go's HTTP client would clean the path for us.
func TestRejectsNonCanonicalPaths(t *testing.T) {
	var hits atomic.Int32
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
	}))
	defer up.Close()

	cfg := baseConfig(up.URL)
	cfg.Routes[0].PathPrefix = "/public"
	h, _ := newHandler(t, cfg)
	front := httptest.NewServer(h)
	defer front.Close()

	status := func(target string) int {
		conn, err := net.Dial("tcp", front.Listener.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		io.WriteString(conn, "GET "+target+" HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
		resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}

	for _, p := range []string{
		"/public/../admin",
		"/public/%2e%2e/admin",
		"/public/%2E%2E/admin",
		"/public/..%2fadmin",
		"/public/./x",
		"/public//x",
		"/public/x/..",
	} {
		if code := status(p); code != http.StatusBadRequest {
			t.Errorf("%s: status %d, want 400", p, code)
		}
	}
	if n := hits.Load(); n != 0 {
		t.Fatalf("%d non-canonical requests reached the upstream", n)
	}

	for _, p := range []string{"/public", "/public/", "/public/a/b/", "/public/a%2Fb", "/public/x?next=../y"} {
		if code := status(p); code != http.StatusOK {
			t.Errorf("%s: status %d, want 200", p, code)
		}
	}
}

func TestPathHasPrefix(t *testing.T) {
	cases := []struct {
		path, prefix string
		want         bool
	}{
		{"/", "/", true},
		{"/x", "/", true},
		{"/api", "/api", true},
		{"/api/", "/api", true},
		{"/api/x", "/api", true},
		{"/apix", "/api", false},
		{"/api/x", "/api/", true},
		{"/ap", "/api", false},
	}
	for _, c := range cases {
		if got := pathHasPrefix(c.path, c.prefix); got != c.want {
			t.Errorf("pathHasPrefix(%q, %q) = %v", c.path, c.prefix, got)
		}
	}
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("condition not met in time")
}

// BenchmarkProxyPassThrough measures the full pipeline (rate limit, route,
// balance, breaker, forward) against a local upstream over loopback.
func BenchmarkProxyPassThrough(b *testing.B) {
	body := strings.Repeat("x", 512)
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		io.WriteString(w, body)
	}))
	defer up.Close()

	cfg := baseConfig(up.URL)
	cfg.RateLimit.RequestsPerSecond = 1_000_000
	cfg.RateLimit.Burst = 1_000_000
	h, err := New(cfg, metrics.New(), quietLog())
	if err != nil {
		b.Fatal(err)
	}
	defer h.Close()

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			req := httptest.NewRequest("GET", "/bench", nil)
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != 200 {
				b.Errorf("status %d", rec.Code)
				return
			}
		}
	})
}

// A protocol upgrade (WebSockets) has to survive past the route timeout and
// pass bytes both ways once switched.
func TestUpgradeTunnelOutlivesRouteTimeout(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Upgrade") != "echo" {
			http.Error(w, "upgrade required", http.StatusUpgradeRequired)
			return
		}
		conn, brw, err := http.NewResponseController(w).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.Close()
		brw.WriteString("HTTP/1.1 101 Switching Protocols\r\nUpgrade: echo\r\nConnection: Upgrade\r\n\r\n")
		brw.Flush()
		io.Copy(conn, brw) // echo until the client closes
	}))
	defer up.Close()

	cfg := baseConfig(up.URL)
	cfg.Routes[0].Timeout.Duration = 50 * time.Millisecond
	h, m := newHandler(t, cfg)
	front := httptest.NewServer(h)
	defer front.Close()

	conn, err := net.Dial("tcp", front.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(3 * time.Second))
	io.WriteString(conn, "GET /ws HTTP/1.1\r\nHost: x\r\nUpgrade: echo\r\nConnection: Upgrade\r\n\r\n")

	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, nil)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("status %d, want 101", resp.StatusCode)
	}

	time.Sleep(150 * time.Millisecond) // well past the 50ms route timeout
	io.WriteString(conn, "ping\n")
	line, err := br.ReadString('\n')
	if err != nil {
		t.Fatalf("tunnel closed early: %v", err)
	}
	if line != "ping\n" {
		t.Fatalf("echo = %q", line)
	}

	conn.Close()
	waitFor(t, func() bool { return m.Status1xx.Load() == 1 })
}
