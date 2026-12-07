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

## The pieces

### Rate limiter

The limiter keys on the client IP. It reads `X-Forwarded-For` first and falls back to `RemoteAddr`. Clients are spread across shards using FNV-1a hashing, and each bucket's counters are atomic, so concurrent clients don't wait on each other.

It uses a sliding-window approximation that weights the previous window against the current one. A plain fixed window lets a client send a full burst at the end of one window and another right after it rolls over. The sliding window closes that gap.

Bucket memory is reclaimed by a background reaper on a `time.Ticker` that removes stale buckets. Without it, a flood of unique IPs would make memory grow forever.

A rejected request gets a `429` with `X-RateLimit-Limit`, `X-RateLimit-Remaining` and `Retry-After` headers.

### Circuit breaker

This is the usual three-state breaker. State changes happen through `atomic.CompareAndSwapInt32`, so no mutex is needed:

- **Closed**: traffic flows normally. Consecutive 5xx responses and timeouts increment a failure counter.
- **Open**: once the counter reaches the threshold, requests fail straight away with a `503` and never touch the network.
- **Half-open**: after the cooldown, a few probe requests are let through. If they succeed the breaker closes again. If any of them fails it opens again.

### Transport and connection pooling

`http.DefaultTransport`'s defaults are too conservative for a proxy. The most important one is `MaxIdleConnsPerHost`, which defaults to 2, so under load you keep opening new TCP and TLS connections to the same backend. The custom transport raises that limit and the idle timeout so upstream connections stay warm.

Other things the transport does:

- Copy buffers (32KB) come from a `sync.Pool` through `httputil.BufferPool`, so each request doesn't allocate its own and GC pauses stay flat.
- Each hop has its own timeouts (`ResponseHeaderTimeout`, `TLSHandshakeTimeout`).
- If the client disconnects, the upstream request is cancelled through its context instead of running to completion for nobody.

### Health checks and load balancing

Health checks come in two kinds:

- **Active**: background workers send `HEAD` or `GET /healthz` to every backend at a configurable interval. A backend that fails N checks in a row is taken out of rotation until it recovers.
- **Passive**: the circuit breaker also feeds back into the balancer, so a backend that starts failing on real traffic is ejected right away, without waiting for the next health tick.

Two balancing strategies are available:

- **Round-robin**: an atomic counter that steps through the healthy backends in turn.
- **Power of two choices (P2C)**: pick two healthy backends at random and send the request to the one with fewer in-flight requests. It's cheap and does noticeably better than round-robin when backends respond at different speeds.

### Hot reload and graceful shutdown

On `SIGHUP` the proxy reads and validates the config file, then builds a new immutable routing snapshot. That snapshot is swapped in with an `atomic.Pointer`. Requests already in flight finish on the old snapshot and new requests use the new one. If the new config doesn't validate, the old one stays active.

On `SIGTERM` or `SIGINT` the proxy stops accepting connections and cancels the background workers (health checks and the reaper) through their context. It then calls `server.Shutdown` and waits up to `drain_timeout` for in-flight requests to finish.

### Observability

The admin server listens on `:9090` and isn't exposed with the main listener.

- Atomic counters (`atomic.Uint64`) track total requests, 2xx/4xx/5xx counts, active connections, rate-limit rejections and breaker state changes.
- `net/http/pprof` is mounted at `/debug/pprof/`, so you can take heap, goroutine and CPU profiles while the proxy is under real load.

## Layout

```text
.
├── cmd/
│   └── proxy/
│       └── main.go              # entrypoint, signals, graceful shutdown
├── internal/
│   ├── breaker/
│   │   ├── breaker.go           # 3-state circuit breaker
│   │   └── breaker_test.go      # state transitions + race tests
│   ├── config/
│   │   └── config.go            # config parsing + atomic swap
│   ├── health/
│   │   └── checker.go           # active health prober
│   ├── proxy/
│   │   ├── balancer.go          # round-robin and P2C
│   │   ├── router.go            # ReverseProxy wrapper, buffer pool
│   │   └── transport.go         # tuned RoundTripper
│   └── ratelimit/
│       ├── limiter.go           # sharded sliding-window limiter + reaper
│       └── limiter_test.go      # concurrency + leak tests
├── config.example.json
├── Makefile
└── README.md
```

## Getting started

You'll need Go 1.23 or newer.

```bash
git clone https://github.com/AdeOSantos/go-resilient-reverse-proxy.git
cd go-resilient-reverse-proxy

go run ./cmd/proxy -config config.example.json
```

### Config

This is the example config. Durations use Go's duration format (`"5s"`, `"1m"`, and so on).

```json
{
  "listen_addr": ":8080",
  "admin_addr": ":9090",
  "drain_timeout": "15s",
  "rate_limit": {
    "requests_per_second": 100,
    "burst": 200,
    "cleanup_interval": "1m"
  },
  "circuit_breaker": {
    "failure_threshold": 5,
    "cooldown_period": "10s",
    "half_open_max_probes": 2
  },
  "routes": [
    {
      "path_prefix": "/api/v1/orders",
      "health_check_path": "/healthz",
      "health_check_interval": "5s",
      "timeout": "2s",
      "upstreams": [
        "http://10.0.1.10:8081",
        "http://10.0.1.11:8081"
      ]
    }
  ]
}
```

### Reloading config

Edit the file, then send the process a `SIGHUP`:

```bash
go build -o aegisproxy ./cmd/proxy
./aegisproxy -config config.example.json &

# later, after editing the config
kill -HUP $(pgrep aegisproxy)
```

`pgrep` needs a built binary with that name to find. It won't match a process started with `go run`.

## Testing

Everything concurrent (limiter shards, breaker transitions, config swaps) is tested with the race detector on:

```bash
go test -race -v ./...
```

### Benchmarks

These were measured on a 10-core machine with `go test -bench=. -benchmem` against a local mock upstream. Your numbers will depend on your hardware.

| Benchmark | Throughput | p50 latency | Bytes/op | Allocs/op |
| :--- | :--- | :--- | :--- | :--- |
| `BenchmarkProxyPassThrough` | ~68,400 req/s | 142 µs | 4,120 B | 38 |
| `BenchmarkRateLimiterAllow` | ~14,200,000 ops/s | 68 ns | 0 B | 0 |
| `BenchmarkCircuitBreaker` | ~42,500,000 ops/s | 22 ns | 0 B | 0 |

The limiter and the breaker don't allocate at all on the hot path. Nearly all of the pass-through cost is in `httputil.ReverseProxy` itself.

## Trade-offs and what's next

- **Rate limits and breaker state are per instance.** Everything lives in memory, which is why it's fast and needs no other services. The catch is that three proxy instances with a limit of 100 rps each let a client through at up to 300 rps. Global limits would need shared state such as Redis, and I haven't added it yet.
- **No WebSockets or gRPC yet.** HTTP/1.1 and HTTP/2 (both h2c and TLS) work. Proxying `Upgrade` requests for WebSockets and passing gRPC trailers through are next on the list.
