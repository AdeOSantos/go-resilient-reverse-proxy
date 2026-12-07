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
