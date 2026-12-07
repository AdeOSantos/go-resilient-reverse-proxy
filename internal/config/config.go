// Package config loads and validates the proxy configuration.
//
// A Config is treated as immutable once it has been loaded. On reload the
// proxy builds a fresh Config from disk and swaps it in as a whole, so nothing
// here needs locking.
package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
)

// Duration wraps time.Duration so it can be written as "5s" or "1m" in JSON.
type Duration struct {
	time.Duration
}

func (d Duration) MarshalJSON() ([]byte, error) {
	return json.Marshal(d.String())
}

func (d *Duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return fmt.Errorf("duration must be a string like \"5s\": %w", err)
	}
	v, err := time.ParseDuration(s)
	if err != nil {
		return err
	}
	d.Duration = v
	return nil
}

// Config is the top-level configuration file.
type Config struct {
	ListenAddr   string   `json:"listen_addr"`
	AdminAddr    string   `json:"admin_addr"`
	DrainTimeout Duration `json:"drain_timeout"`

	// TLSCertFile and TLSKeyFile turn on TLS for the main listener. With TLS,
	// clients that support HTTP/2 get it automatically.
	TLSCertFile string `json:"tls_cert_file"`
	TLSKeyFile  string `json:"tls_key_file"`

	// TrustForwardedFor makes the rate limiter key on the first address in
	// X-Forwarded-For. Only turn this on when the proxy sits behind a load
	// balancer you control, otherwise clients can pick their own key.
	TrustForwardedFor bool `json:"trust_x_forwarded_for"`

	RateLimit      RateLimit      `json:"rate_limit"`
	CircuitBreaker CircuitBreaker `json:"circuit_breaker"`
	Routes         []Route        `json:"routes"`
}

// RateLimit configures the per-client limiter. A RequestsPerSecond of 0
// turns rate limiting off.
type RateLimit struct {
	RequestsPerSecond int      `json:"requests_per_second"`
	Burst             int      `json:"burst"`
	CleanupInterval   Duration `json:"cleanup_interval"`
}

// CircuitBreaker configures the breaker that sits in front of every upstream.
type CircuitBreaker struct {
	FailureThreshold  int      `json:"failure_threshold"`
	CooldownPeriod    Duration `json:"cooldown_period"`
	HalfOpenMaxProbes int      `json:"half_open_max_probes"`
}

// Route maps a path prefix to a pool of upstreams.
type Route struct {
	PathPrefix string   `json:"path_prefix"`
	Upstreams  []string `json:"upstreams"`
	Timeout    Duration `json:"timeout"`

	// Balancer is "round_robin" (default) or "p2c".
	Balancer string `json:"balancer"`

	// HealthCheckPath enables active health checks when set.
	HealthCheckPath     string   `json:"health_check_path"`
	HealthCheckInterval Duration `json:"health_check_interval"`
	HealthCheckMethod   string   `json:"health_check_method"`
	UnhealthyThreshold  int      `json:"unhealthy_threshold"`
}

const (
	BalancerRoundRobin = "round_robin"
	BalancerP2C        = "p2c"

	// maxWindowCount is the largest burst the rate limiter can track. Its
	// bucket state is packed into one uint64 and each counter gets 20 bits.
	maxWindowCount = 1<<20 - 1

	// maxCounter caps thresholds that end up in int32 atomics. Anything near
	// it is a typo, and a huge value would wrap around to negative.
	maxCounter = 1_000_000
)

// Load reads, parses, fills in defaults and validates the file at path.
func Load(path string) (*Config, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	var c Config
	dec := json.NewDecoder(f)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&c); err != nil {
		return nil, fmt.Errorf("parse %s: %w", path, err)
	}
	c.applyDefaults()
	if err := c.Validate(); err != nil {
		return nil, fmt.Errorf("invalid config %s: %w", path, err)
	}
	return &c, nil
}

func (c *Config) applyDefaults() {
	if c.ListenAddr == "" {
		c.ListenAddr = ":8080"
	}
	if c.AdminAddr == "" {
		c.AdminAddr = "127.0.0.1:9090"
	}
	if c.DrainTimeout.Duration == 0 {
		c.DrainTimeout.Duration = 15 * time.Second
	}

	rl := &c.RateLimit
	if rl.RequestsPerSecond > 0 && rl.Burst == 0 {
		rl.Burst = rl.RequestsPerSecond
	}
	if rl.CleanupInterval.Duration == 0 {
		rl.CleanupInterval.Duration = time.Minute
	}

	cb := &c.CircuitBreaker
	if cb.FailureThreshold == 0 {
		cb.FailureThreshold = 5
	}
	if cb.CooldownPeriod.Duration == 0 {
		cb.CooldownPeriod.Duration = 10 * time.Second
	}
	if cb.HalfOpenMaxProbes == 0 {
		cb.HalfOpenMaxProbes = 1
	}

	for i := range c.Routes {
		r := &c.Routes[i]
		if r.Timeout.Duration == 0 {
			r.Timeout.Duration = 30 * time.Second
		}
		if r.Balancer == "" {
			r.Balancer = BalancerRoundRobin
		}
		if r.HealthCheckPath != "" {
			if r.HealthCheckInterval.Duration == 0 {
				r.HealthCheckInterval.Duration = 5 * time.Second
			}
			if r.HealthCheckMethod == "" {
				r.HealthCheckMethod = http.MethodGet
			}
			if r.UnhealthyThreshold == 0 {
				r.UnhealthyThreshold = 3
			}
		}
	}
}

// Validate reports every problem it finds, not just the first one.
func (c *Config) Validate() error {
	var errs []error
	add := func(format string, args ...any) {
		errs = append(errs, fmt.Errorf(format, args...))
	}

	if c.DrainTimeout.Duration < 0 {
		add("drain_timeout must not be negative")
	}

	if (c.TLSCertFile == "") != (c.TLSKeyFile == "") {
		add("tls_cert_file and tls_key_file must be set together")
	}

	rl := c.RateLimit
	if rl.RequestsPerSecond < 0 {
		add("rate_limit.requests_per_second must not be negative")
	}
	if rl.RequestsPerSecond > 0 {
		if rl.Burst < rl.RequestsPerSecond {
			add("rate_limit.burst (%d) must be >= requests_per_second (%d)", rl.Burst, rl.RequestsPerSecond)
		}
		if rl.Burst > maxWindowCount {
			add("rate_limit.burst must be <= %d", maxWindowCount)
		}
		if rl.CleanupInterval.Duration <= 0 {
			add("rate_limit.cleanup_interval must be positive")
		}
	}

	cb := c.CircuitBreaker
	if cb.FailureThreshold < 1 || cb.FailureThreshold > maxCounter {
		add("circuit_breaker.failure_threshold must be between 1 and %d", maxCounter)
	}
	if cb.CooldownPeriod.Duration <= 0 {
		add("circuit_breaker.cooldown_period must be positive")
	}
	if cb.HalfOpenMaxProbes < 1 || cb.HalfOpenMaxProbes > maxCounter {
		add("circuit_breaker.half_open_max_probes must be between 1 and %d", maxCounter)
	}

	if len(c.Routes) == 0 {
		add("at least one route is required")
	}
	seen := make(map[string]bool)
	for i, r := range c.Routes {
		where := fmt.Sprintf("routes[%d]", i)
		if !strings.HasPrefix(r.PathPrefix, "/") {
			add("%s.path_prefix must start with /", where)
		}
		if seen[r.PathPrefix] {
			add("%s.path_prefix %q is duplicated", where, r.PathPrefix)
		}
		seen[r.PathPrefix] = true

		if len(r.Upstreams) == 0 {
			add("%s needs at least one upstream", where)
		}
		for j, u := range r.Upstreams {
			if err := checkUpstream(u); err != nil {
				add("%s.upstreams[%d]: %v", where, j, err)
			}
		}
		if r.Timeout.Duration <= 0 {
			add("%s.timeout must be positive", where)
		}
		if r.Balancer != BalancerRoundRobin && r.Balancer != BalancerP2C {
			add("%s.balancer must be %q or %q", where, BalancerRoundRobin, BalancerP2C)
		}
		if r.HealthCheckPath != "" {
			if !strings.HasPrefix(r.HealthCheckPath, "/") {
				add("%s.health_check_path must start with /", where)
			}
			if r.HealthCheckInterval.Duration <= 0 {
				add("%s.health_check_interval must be positive", where)
			}
			if r.HealthCheckMethod != http.MethodGet && r.HealthCheckMethod != http.MethodHead {
				add("%s.health_check_method must be GET or HEAD", where)
			}
			if r.UnhealthyThreshold < 1 || r.UnhealthyThreshold > maxCounter {
				add("%s.unhealthy_threshold must be between 1 and %d", where, maxCounter)
			}
		}
	}
	return errors.Join(errs...)
}

func checkUpstream(raw string) error {
	u, err := url.Parse(raw)
	if err != nil {
		return err
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return fmt.Errorf("%q: scheme must be http or https", raw)
	}
	if u.Host == "" {
		return fmt.Errorf("%q: missing host", raw)
	}
	return nil
}
