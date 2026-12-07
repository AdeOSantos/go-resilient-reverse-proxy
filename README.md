# go-resilient-reverse-proxy

A small Layer 7 reverse proxy written in Go, using nothing but the standard library.

I built this to understand what actually happens at the edge of a microservices setup: how you stop one noisy client from taking everything down, how you avoid hammering a backend that's already dying, and how you change config without dropping connections. It uses `net/http/httputil`, `sync/atomic` and `context` and has no third-party dependencies (`go.mod` has no `require` lines).

It handles:

- per-client rate limiting with a sliding window
- a circuit breaker for each upstream
- active health checks, plus passive ejection through the breakers
- round-robin and P2C load balancing
- hot config reload on `SIGHUP`, and graceful shutdown
- metrics, upstream status and `pprof` on a separate admin port
- optional TLS (with HTTP/2) and WebSocket pass-through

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
│ 2. Load Balancer  │ ──(no healthy upstream: 503)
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

None of these steps takes a lock. Each request reads the current config snapshot once through an `atomic.Pointer` and works with that snapshot until it finishes.

## The pieces

### Rate limiter

The limiter keys on the client's IP, which by default is the TCP peer address. If you set `trust_x_forwarded_for`, it uses the **last** address in `X-Forwarded-For` instead, which is the one your own load balancer appended. Anything to the left of that came from the client and can say whatever it likes. Only turn the option on when exactly one load balancer you control sits in front of the proxy.

IPv6 clients are grouped by their /64. A single host usually owns a whole /64, so keying on the full address would let it rotate through addresses to dodge the limit and fill memory with buckets.

**The algorithm.** You configure `requests_per_second` and `burst`. The limiter turns those into windows that are `burst / rate` seconds long, each allowing up to `burst` requests. For example, `rate=100, burst=200` means 2 second windows with 200 requests each. That averages out to 100 req/s while a quiet client can still send a quick burst.

A plain fixed window lets a client send a full burst at the very end of one window and another one right after it rolls over. To close that gap, the count from the previous window is carried forward, weighted by how much of it still overlaps the sliding window. There's a test that checks a burst right before a boundary still counts against the start of the next window.

**No locks.** Each client bucket keeps its whole state in one `uint64`: 24 bits of window index plus 20 bits each for the previous and current counts. Admitting a request is a single compare-and-swap. Buckets live in 64 `sync.Map` shards picked by an FNV-1a hash of the key. The 20-bit counters are why `burst` is capped at about one million per window.

**Memory.** A reaper goroutine on a `time.Ticker` (`cleanup_interval`) deletes buckets that have been idle for two windows, because by then they can't affect any decision. A test floods the limiter with 250k unique IPs and checks that the heap comes back down afterwards.

**Headers.** Every response gets `X-RateLimit-Limit` and `X-RateLimit-Remaining`. A rejected request gets a `429` with `Retry-After`.

### Circuit breaker

Every upstream has its own breaker with the usual three states. Transitions happen through `CompareAndSwap` on an `atomic.Int32`, so there's no mutex:

- **Closed**: traffic flows normally. Consecutive failures increment a counter, and any success resets it.
- **Open**: once the counter reaches `failure_threshold`, requests to that upstream fail straight away with a `503` and never touch the network.
- **Half-open**: after `cooldown_period`, up to `half_open_max_probes` requests are let through. If all of them succeed the breaker closes. If any of them fails it opens again and the cooldown restarts.

**What counts as a failure:** a 5xx from the upstream, a connection error (returned to the client as `502`), or hitting the route timeout (`504`). A client that hangs up or gives up early is *not* a failure. Early on, impatient clients were tripping the breaker on healthy backends. The proxy now attaches a cause to the route timeout (`context.WithTimeoutCause`), which lets it tell "upstream too slow" apart from "client went away".

Each half-open round has a generation number. A slow probe from an earlier round can't close the breaker during a later one.

### Transport and connection pooling

`http.DefaultTransport`'s defaults are too conservative for a proxy. The most important one is `MaxIdleConnsPerHost`, which defaults to 2, so under load you keep opening new TCP and TLS connections to the same backend. The custom transport keeps up to 256 idle connections per host for 90 seconds and never reads `HTTP_PROXY` from the environment.

Other things the transport does:

- **Buffer pool.** Copy buffers (32KB) come from a `sync.Pool` through `httputil.BufferPool`. The pool stores `*[32768]byte` rather than `[]byte`, because putting a slice into a `sync.Pool` allocates on every `Put`. A test checks that `Get`/`Put` allocates nothing.
- **Timeouts.** Each route has a `timeout` that covers the whole upstream request. The transport also sets backstops for dialing, the TLS handshake and response headers.
- **Cancellation.** If the client disconnects, the upstream request is cancelled through its context instead of running to completion for nobody.
- **Streaming.** Server-sent events and other streamed responses are flushed straight through to the client, not buffered.

### Health checks and load balancing

Health checks come in two kinds:

- **Active**: if a route sets `health_check_path`, each of its upstreams is probed with `GET` or `HEAD` every `health_check_interval`, starting immediately at startup. Any 2xx or 3xx counts as healthy. After `unhealthy_threshold` failures in a row the upstream is taken out of rotation, and one good probe brings it back.
- **Passive**: an upstream whose breaker is open is skipped by the balancer as well. A backend that starts failing on real traffic drops out right away, without waiting for the next probe.

Two balancing strategies are available, set per route with `balancer`:

- **`round_robin`** (default): an atomic counter that steps through the available backends in turn.
- **`p2c`**: power of two choices. It picks two backends at random and sends the request to the one with fewer requests in flight. It needs no shared state and handles a slow backend much better than round-robin, because the slow one keeps more requests in flight and loses most comparisons.

If every upstream in a route is unhealthy or has an open breaker, the client gets a `503`.

### Hot reload and graceful shutdown

On `SIGHUP` the proxy reads and validates the config file, then builds a new immutable snapshot: routes, backends, breakers and limiter. The snapshot is swapped in with an `atomic.Pointer`. Requests already in flight finish on the old snapshot and new requests use the new one, which a test checks with ten requests held open across a reload. Once the swap is done, the old snapshot's health checkers and reaper are stopped.

If the file doesn't parse or doesn't validate, the old config stays active and the error is logged and counted. A few honest caveats:

- `listen_addr`, `admin_addr` and the TLS files are only read at startup, so changing them needs a restart.
- Breaker state, health state and rate-limit counters start fresh after a reload.

On `SIGTERM` or `SIGINT` the proxy stops the background workers and calls `server.Shutdown`. That stops accepting new connections and waits up to `drain_timeout` for in-flight requests to finish. Any connections still open when the timeout runs out are closed. I tested this by hand with a 2 second upstream request: it completed with a 200 while new connections were refused.

### Observability

The admin server listens on `admin_addr`, which defaults to `127.0.0.1:9090`, so pprof isn't exposed to the network by accident.

| Endpoint | What you get |
| :--- | :--- |
| `GET /metrics` | JSON counters: requests, responses by status class, active connections, in-flight requests, rate-limit rejections, breaker rejections and transitions, upstream errors, client cancellations, reloads |
| `GET /upstreams` | each upstream with its route, health, breaker state and in-flight count |
| `GET /healthz` | `ok`, for the proxy's own liveness check |
| `/debug/pprof/` | the standard `net/http/pprof` handlers (heap, goroutines, CPU profile, trace) |

The admin endpoints have no authentication. If `admin_addr` isn't a loopback address, the proxy logs a warning at startup.

All the counters are `atomic.Uint64` or `atomic.Int64` values, so recording a request never takes a lock. Logs use `log/slog`, as text by default or as JSON with `-log-json`.

## Layout

```text
.
├── cmd/
│   └── proxy/
│       └── main.go              # entrypoint, signals, admin server, graceful shutdown
├── internal/
│   ├── breaker/
│   │   ├── breaker.go           # lock-free 3-state circuit breaker
│   │   └── breaker_test.go      # state transitions, probe limits, race tests
│   ├── config/
│   │   ├── config.go            # JSON parsing, defaults, validation
│   │   └── config_test.go
│   ├── health/
│   │   ├── checker.go           # active health prober
│   │   └── checker_test.go
│   ├── metrics/
│   │   ├── metrics.go           # atomic counters + JSON handler
│   │   └── metrics_test.go
│   ├── proxy/
│   │   ├── balancer.go          # backends, round-robin and P2C
│   │   ├── balancer_test.go
│   │   ├── router.go            # the request pipeline + atomic snapshot swap
│   │   ├── router_test.go       # end-to-end tests against real upstreams
│   │   └── transport.go         # tuned http.Transport + buffer pool
│   └── ratelimit/
│       ├── limiter.go           # sharded sliding-window limiter + reaper
│       └── limiter_test.go      # concurrency, boundary and memory leak tests
├── config.example.json
├── Makefile
└── README.md
```

## Getting started

You'll need Go 1.23 or newer.

```bash
git clone https://github.com/AdeOSantos/go-resilient-reverse-proxy.git
cd go-resilient-reverse-proxy

make build                      # builds bin/go-resilient-reverse-proxy
./bin/go-resilient-reverse-proxy -config config.example.json
```

The example config points at `10.0.1.x` addresses, so change `upstreams` to something that's running locally. The quickest way to try it is with two throwaway servers:

```bash
mkdir -p /tmp/up1 /tmp/up2
echo one > /tmp/up1/index.html; echo ok > /tmp/up1/healthz
echo two > /tmp/up2/index.html; echo ok > /tmp/up2/healthz
(cd /tmp/up1 && python3 -m http.server 8081) &
(cd /tmp/up2 && python3 -m http.server 8082) &
```

Then set `"upstreams": ["http://127.0.0.1:8081", "http://127.0.0.1:8082"]` and a `path_prefix` of `/` in your config and `curl localhost:8080/` a few times.

### Config

Every field below is shown with its default. Durations use Go's duration format (`"5s"`, `"1m"`, and so on). Unknown fields are rejected, so a typo fails loudly instead of being silently ignored.

```json
{
  "listen_addr": ":8080",
  "admin_addr": "127.0.0.1:9090",
  "drain_timeout": "15s",
  "tls_cert_file": "",
  "tls_key_file": "",
  "trust_x_forwarded_for": false,
  "rate_limit": {
    "requests_per_second": 0,
    "burst": 0,
    "cleanup_interval": "1m"
  },
  "circuit_breaker": {
    "failure_threshold": 5,
    "cooldown_period": "10s",
    "half_open_max_probes": 1
  },
  "routes": [
    {
      "path_prefix": "/api/v1/orders",
      "upstreams": ["http://10.0.1.10:8081", "http://10.0.1.11:8081"],
      "timeout": "30s",
      "balancer": "round_robin",
      "health_check_path": "",
      "health_check_interval": "5s",
      "health_check_method": "GET",
      "unhealthy_threshold": 3
    }
  ]
}
```

A few notes on these fields:

- **Rate limiting** is off when `requests_per_second` is `0`. If you leave `burst` out, it defaults to the rate.
- **Routes** match on whole path segments, so `/api` matches `/api` and `/api/users` but not `/apiary`. When several routes match, the longest prefix wins. The path is forwarded unchanged.
- **Paths must be canonical.** Requests whose path contains `.` or `..` segments or doubled slashes get a `400`, including encoded forms like `%2e%2e`. Without this check, `/public/../admin` would match the `/public` route, and the upstream would resolve it to `/admin`.
- **TLS** is on when both `tls_cert_file` and `tls_key_file` are set. Clients that support HTTP/2 get it automatically.
- **Health checks** only run for routes that set `health_check_path`.

### Reloading config

Edit the file, then send the process a `SIGHUP`:

```bash
kill -HUP $(pidof go-resilient-reverse-proxy)
```

Use `pidof` rather than `pgrep -x`. Linux cuts process names off at 15 characters, so `pgrep -x` never matches this binary. Neither will find a process started with `go run`, so build the binary first.

## Testing

```bash
make race     # go test -race ./...
make cover    # writes coverage.html
make bench
```

The proxy tests run real `httptest` upstreams through the whole pipeline. They cover routing, `X-Forwarded-For` handling, 429s, breaker trips and recovery, passive ejection, active health checks, 502/504 mapping, client cancellation, reloads under load, streaming and WebSocket upgrades. Statement coverage is between 86% and 100% depending on the package.

### Benchmarks

Measured with `go test -bench=. -benchmem -count=5` on a 5-vCPU laptop VM (Intel Core 7 150U, Linux under WSL2). Your numbers will depend on your hardware. Each benchmark runs with `RunParallel`, so ns/op is wall time divided by the operations done across all cores.

| Benchmark | ns/op | Throughput | Bytes/op | Allocs/op |
| :--- | :--- | :--- | :--- | :--- |
| `BenchmarkProxyPassThrough` | 25–36 µs | ~28k–40k req/s | ~14.3 KB | 112 |
| `BenchmarkRateLimiterAllow` | 33–45 ns | ~22M–30M ops/s | 0 B | 0 |
| `BenchmarkCircuitBreaker` | 1.1–1.4 ns | ~700M–900M ops/s | 0 B | 0 |

Some context for reading these:

- **Pass-through** is a full request through the pipeline to a loopback upstream, with the upstream server running in the same process and sharing the same 5 cores. Its bytes and allocs include building the test request and recorder, plus the upstream's own handling, so the cost of the proxy alone is lower.
- **The rate limiter and breaker** allocate nothing on the hot path.
- **The breaker** is cheap because a closed breaker only does atomic loads. The failure counter isn't written while things are healthy.

## Trade-offs and what's next

- **Rate limits and breaker state are per instance.** Everything lives in memory, which is why it's fast and needs no other services. The catch is that three proxy instances with a limit of 100 rps each let a client through at up to 300 rps. Global limits would need shared state such as Redis, and I haven't added it yet.
- **State resets on reload.** Carrying breaker and health state across reloads for upstreams that didn't change would be a nice improvement.
- **No gRPC yet.** gRPC needs HTTP/2 all the way to the upstream, including h2c for plain-text backends, and trailers passed through. WebSockets already work, and the route timeout is skipped for upgraded connections so they aren't cut off.
- **No connection cap and no WebSocket idle timeout.** Slow clients are limited by `ReadHeaderTimeout` and the route timeout, but there's no ceiling on open connections. In production you'd also want a connection limit at the load balancer or OS level.
- **Metrics are JSON, not Prometheus.** That was deliberate, to keep the standard-library-only rule. The text exposition format would be easy to add.
