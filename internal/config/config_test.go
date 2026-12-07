package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func writeConfig(t *testing.T, body string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestLoadAppliesDefaults(t *testing.T) {
	p := writeConfig(t, `{
		"rate_limit": {"requests_per_second": 50},
		"routes": [{
			"path_prefix": "/api",
			"upstreams": ["http://127.0.0.1:9001"],
			"health_check_path": "/healthz"
		}]
	}`)

	c, err := Load(p)
	if err != nil {
		t.Fatal(err)
	}
	if c.ListenAddr != ":8080" {
		t.Errorf("ListenAddr = %q", c.ListenAddr)
	}
	if c.RateLimit.Burst != 50 {
		t.Errorf("Burst = %d, want it to default to requests_per_second", c.RateLimit.Burst)
	}
	r := c.Routes[0]
	if r.Balancer != BalancerRoundRobin {
		t.Errorf("Balancer = %q", r.Balancer)
	}
	if r.HealthCheckInterval.Duration != 5*time.Second {
		t.Errorf("HealthCheckInterval = %v", r.HealthCheckInterval)
	}
	if r.HealthCheckMethod != "GET" || r.UnhealthyThreshold != 3 {
		t.Errorf("health defaults not applied: %+v", r)
	}
}

func TestLoadExampleConfig(t *testing.T) {
	if _, err := Load("../../config.example.json"); err != nil {
		t.Fatalf("example config should load cleanly: %v", err)
	}
}

func TestLoadParsesDurations(t *testing.T) {
	p := writeConfig(t, `{
		"drain_timeout": "3s",
		"circuit_breaker": {"cooldown_period": "250ms"},
		"routes": [{"path_prefix": "/", "upstreams": ["http://a:1"], "timeout": "2s"}]
	}`)
	c, err := Load(p)
	if err != nil {
		t.Fatal(err)
	}
	if c.DrainTimeout.Duration != 3*time.Second {
		t.Errorf("DrainTimeout = %v", c.DrainTimeout)
	}
	if c.CircuitBreaker.CooldownPeriod.Duration != 250*time.Millisecond {
		t.Errorf("CooldownPeriod = %v", c.CircuitBreaker.CooldownPeriod)
	}
	if c.Routes[0].Timeout.Duration != 2*time.Second {
		t.Errorf("Timeout = %v", c.Routes[0].Timeout)
	}
}

func TestLoadRejectsBadInput(t *testing.T) {
	cases := map[string]struct {
		body string
		want string
	}{
		"bad duration": {
			`{"drain_timeout": "soon", "routes": [{"path_prefix": "/", "upstreams": ["http://a:1"]}]}`,
			"invalid duration",
		},
		"numeric duration": {
			`{"drain_timeout": 5, "routes": [{"path_prefix": "/", "upstreams": ["http://a:1"]}]}`,
			"duration must be a string",
		},
		"unknown field": {
			`{"listen": ":80", "routes": [{"path_prefix": "/", "upstreams": ["http://a:1"]}]}`,
			"unknown field",
		},
		"no routes": {
			`{}`,
			"at least one route",
		},
		"bad scheme": {
			`{"routes": [{"path_prefix": "/", "upstreams": ["ftp://a:1"]}]}`,
			"scheme must be http or https",
		},
		"relative prefix": {
			`{"routes": [{"path_prefix": "api", "upstreams": ["http://a:1"]}]}`,
			"must start with /",
		},
		"duplicate prefix": {
			`{"routes": [
				{"path_prefix": "/a", "upstreams": ["http://a:1"]},
				{"path_prefix": "/a", "upstreams": ["http://b:1"]}
			]}`,
			"duplicated",
		},
		"unknown balancer": {
			`{"routes": [{"path_prefix": "/", "upstreams": ["http://a:1"], "balancer": "random"}]}`,
			"balancer must be",
		},
		"burst below rate": {
			`{"rate_limit": {"requests_per_second": 100, "burst": 10},
			  "routes": [{"path_prefix": "/", "upstreams": ["http://a:1"]}]}`,
			"burst (10) must be >= requests_per_second (100)",
		},
		"burst too large": {
			`{"rate_limit": {"requests_per_second": 100, "burst": 5000000},
			  "routes": [{"path_prefix": "/", "upstreams": ["http://a:1"]}]}`,
			"burst must be <=",
		},
		"tls half configured": {
			`{"tls_cert_file": "cert.pem", "routes": [{"path_prefix": "/", "upstreams": ["http://a:1"]}]}`,
			"must be set together",
		},
		"absurd threshold": {
			`{"circuit_breaker": {"failure_threshold": 99999999999},
			  "routes": [{"path_prefix": "/", "upstreams": ["http://a:1"]}]}`,
			"failure_threshold must be between 1 and",
		},
		"bad health method": {
			`{"routes": [{"path_prefix": "/", "upstreams": ["http://a:1"],
			  "health_check_path": "/h", "health_check_method": "POST"}]}`,
			"GET or HEAD",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := Load(writeConfig(t, tc.body))
			if err == nil {
				t.Fatal("expected an error")
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error %q does not mention %q", err, tc.want)
			}
		})
	}
}

func TestValidateReportsAllErrors(t *testing.T) {
	c := &Config{
		CircuitBreaker: CircuitBreaker{FailureThreshold: 0},
		Routes:         []Route{{PathPrefix: "x"}},
	}
	err := c.Validate()
	if err == nil {
		t.Fatal("expected errors")
	}
	for _, want := range []string{"failure_threshold", "path_prefix", "at least one upstream"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("missing %q in %q", want, err)
		}
	}
}
