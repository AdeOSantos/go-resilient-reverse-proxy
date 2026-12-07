package health

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

type target struct {
	url     string
	healthy atomic.Bool
	flips   atomic.Int32
}

func newTarget(url string) *target {
	t := &target{url: url}
	t.healthy.Store(true)
	return t
}

func (t *target) HealthURL() string { return t.url }
func (t *target) Healthy() bool     { return t.healthy.Load() }
func (t *target) SetHealthy(v bool) {
	t.healthy.Store(v)
	t.flips.Add(1)
}

func quietLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func TestMarksUnhealthyAfterThresholdAndRecovers(t *testing.T) {
	var status atomic.Int32
	status.Store(http.StatusOK)
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if r.URL.Path != "/healthz" {
			t.Errorf("probed %q", r.URL.Path)
		}
		w.WriteHeader(int(status.Load()))
	}))
	defer srv.Close()

	tg := newTarget(srv.URL + "/healthz")
	c := &Checker{Interval: 10 * time.Millisecond, Threshold: 3, Log: quietLogger()}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go c.Watch(ctx, tg)

	eventually(t, "first probe", func() bool { return hits.Load() >= 2 })
	if !tg.Healthy() {
		t.Fatal("healthy backend marked down")
	}

	status.Store(http.StatusServiceUnavailable)
	before := hits.Load()
	eventually(t, "backend marked unhealthy", func() bool { return !tg.Healthy() })
	if n := hits.Load() - before; n < 3 {
		t.Fatalf("marked down after %d failed probes, threshold is 3", n)
	}

	status.Store(http.StatusOK)
	eventually(t, "backend healthy again", func() bool { return tg.Healthy() })
}

func TestConnectionRefusedIsUnhealthy(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	url := srv.URL + "/healthz"
	srv.Close() // nothing listening any more

	tg := newTarget(url)
	c := &Checker{Interval: 5 * time.Millisecond, Threshold: 1, Log: quietLogger()}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go c.Watch(ctx, tg)

	eventually(t, "dead backend marked unhealthy", func() bool { return !tg.Healthy() })
}

func TestHeadMethodAndTimeout(t *testing.T) {
	var method atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		method.Store(r.Method)
		time.Sleep(100 * time.Millisecond) // slower than the probe timeout
	}))
	defer srv.Close()

	tg := newTarget(srv.URL + "/")
	c := &Checker{
		Interval:  10 * time.Millisecond,
		Timeout:   20 * time.Millisecond,
		Method:    http.MethodHead,
		Threshold: 1,
		Log:       quietLogger(),
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go c.Watch(ctx, tg)

	eventually(t, "slow backend marked unhealthy", func() bool { return !tg.Healthy() })
	if m, _ := method.Load().(string); m != http.MethodHead {
		t.Fatalf("method = %q, want HEAD", m)
	}
}

func TestWatchStopsOnCancel(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	defer srv.Close()

	c := &Checker{Interval: time.Millisecond, Log: quietLogger()}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		c.Watch(ctx, newTarget(srv.URL))
		close(done)
	}()
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Watch kept running after cancel")
	}
}
