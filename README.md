# AegisProxy

A small Layer 7 reverse proxy written in Go, using nothing but the standard library.

I built this to understand what actually happens at the edge of a microservices setup: how you stop one noisy client from taking everything down, how you avoid hammering a backend that's already dying, and how you change config without dropping connections. It uses `net/http/httputil`, `sync/atomic` and `context` and no third-party packages.

It handles:

- per-client rate limiting
- circuit breaking for upstreams that are failing
- active and passive health checks
- round-robin and P2C load balancing
- hot config reload on `SIGHUP`, and graceful shutdown
- metrics and `pprof` on a separate admin port

## How a request flows through it

Every request goes through the same four steps, in this order:

```text
  Client Request
        │
        ▼
┌───────────────────┐
│  1. Rate Limiter  │ ──(429 Too Many Requests)──▶ Reject
└───────────────────┘
        │
        ▼
┌───────────────────┐
│ 2. Load Balancer  │ ──(Picks Healthy Node)
└───────────────────┘
        │
        ▼
┌───────────────────┐
│3. Circuit Breaker │ ──(503 Service Unavailable)─▶ Fast-Fail
└───────────────────┘
        │
        ▼
┌───────────────────┐
│ 4. Reverse Proxy  │ ──(Custom RoundTripper)───▶ Upstream Backend
└───────────────────┘
```

None of these steps takes a global lock, so the pipeline doesn't serialize under load.
