package metrics

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestObserveStatus(t *testing.T) {
	m := New()
	for _, c := range []int{101, 200, 204, 301, 404, 429, 500, 503} {
		m.ObserveStatus(c)
	}
	s := m.Snapshot()
	if s.Requests != 8 {
		t.Fatalf("requests = %d", s.Requests)
	}
	want := map[string]uint64{"1xx": 1, "2xx": 2, "3xx": 1, "4xx": 2, "5xx": 2}
	for k, v := range want {
		if s.Status[k] != v {
			t.Errorf("%s = %d, want %d", k, s.Status[k], v)
		}
	}
}

func TestConnState(t *testing.T) {
	m := New()
	m.ConnState(nil, http.StateNew)
	m.ConnState(nil, http.StateNew)
	m.ConnState(nil, http.StateActive)
	m.ConnState(nil, http.StateIdle)
	m.ConnState(nil, http.StateClosed)
	if got := m.ActiveConns.Load(); got != 1 {
		t.Fatalf("active = %d, want 1", got)
	}
}

func TestHandlerServesJSON(t *testing.T) {
	m := New()
	m.RateLimited.Add(3)
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))

	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Fatalf("content type %q", ct)
	}
	var s Snapshot
	if err := json.Unmarshal(rec.Body.Bytes(), &s); err != nil {
		t.Fatal(err)
	}
	if s.RateLimited != 3 {
		t.Fatalf("rate_limited_total = %d", s.RateLimited)
	}
}
