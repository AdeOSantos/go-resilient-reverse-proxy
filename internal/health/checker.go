// Package health actively probes upstreams in the background and flips them
// in and out of rotation.
package health

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"time"
)

// Target is something the checker can probe. The proxy's backends implement it.
type Target interface {
	// HealthURL is the full URL to probe, e.g. http://10.0.1.10:8081/healthz.
	HealthURL() string
	SetHealthy(bool)
	Healthy() bool
}

// Checker probes targets on a fixed interval.
type Checker struct {
	Client   *http.Client
	Interval time.Duration
	// Timeout bounds a single probe. Defaults to Interval, capped at 5s.
	Timeout time.Duration
	// Method is GET or HEAD.
	Method string
	// Threshold is how many failed probes in a row take a target out.
	// A single successful probe brings it back.
	Threshold int
	Log       *slog.Logger
}

// Watch probes t until ctx is cancelled. It checks once straight away so a
// dead backend is caught at startup rather than one interval later.
func (c *Checker) Watch(ctx context.Context, t Target) {
	c.defaults()
	ticker := time.NewTicker(c.Interval)
	defer ticker.Stop()

	failures := 0
	for {
		err := c.probe(ctx, t.HealthURL())
		if ctx.Err() != nil {
			return
		}
		if err == nil {
			failures = 0
			if !t.Healthy() {
				t.SetHealthy(true)
				c.Log.Info("upstream healthy again", "url", t.HealthURL())
			}
		} else {
			failures++
			if failures >= c.Threshold && t.Healthy() {
				t.SetHealthy(false)
				c.Log.Warn("upstream marked unhealthy", "url", t.HealthURL(),
					"consecutive_failures", failures, "err", err)
			}
		}

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (c *Checker) defaults() {
	if c.Client == nil {
		c.Client = http.DefaultClient
	}
	if c.Interval <= 0 {
		c.Interval = 5 * time.Second
	}
	if c.Timeout <= 0 {
		c.Timeout = min(c.Interval, 5*time.Second)
	}
	if c.Method == "" {
		c.Method = http.MethodGet
	}
	if c.Threshold < 1 {
		c.Threshold = 3
	}
	if c.Log == nil {
		c.Log = slog.Default()
	}
}

// probe treats any 2xx or 3xx as healthy.
func (c *Checker) probe(ctx context.Context, url string) error {
	ctx, cancel := context.WithTimeout(ctx, c.Timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, c.Method, url, nil)
	if err != nil {
		return err
	}
	req.Header.Set("User-Agent", "go-resilient-reverse-proxy-healthcheck")
	resp, err := c.Client.Do(req)
	if err != nil {
		return err
	}
	// Drain a little so the connection can be reused, but don't let a
	// chatty health endpoint keep us busy.
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4<<10))
	resp.Body.Close()

	if resp.StatusCode >= 400 {
		return &StatusError{Code: resp.StatusCode}
	}
	return nil
}

// StatusError is returned for probes that got an unhealthy status code.
type StatusError struct{ Code int }

func (e *StatusError) Error() string {
	return "health check returned " + http.StatusText(e.Code)
}
