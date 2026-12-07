// Command proxy runs go-resilient-reverse-proxy.
//
//	proxy -config config.json
//
// SIGHUP reloads the config file without dropping connections.
// SIGINT / SIGTERM stop accepting new connections and drain the ones in flight.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/pprof"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/AdeOSantos/go-resilient-reverse-proxy/internal/config"
	"github.com/AdeOSantos/go-resilient-reverse-proxy/internal/metrics"
	"github.com/AdeOSantos/go-resilient-reverse-proxy/internal/proxy"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "go-resilient-reverse-proxy:", err)
		os.Exit(1)
	}
}

func run() error {
	configPath := flag.String("config", "config.json", "path to the JSON config file")
	logJSON := flag.Bool("log-json", false, "log as JSON instead of text")
	flag.Parse()

	var logHandler slog.Handler = slog.NewTextHandler(os.Stderr, nil)
	if *logJSON {
		logHandler = slog.NewJSONHandler(os.Stderr, nil)
	}
	log := slog.New(logHandler)
	slog.SetDefault(log)

	cfg, err := config.Load(*configPath)
	if err != nil {
		return err
	}

	m := metrics.New()
	handler, err := proxy.New(cfg, m, log)
	if err != nil {
		return err
	}
	defer handler.Close()

	srv := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           handler,
		ConnState:         m.ConnState,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
		ErrorLog:          slog.NewLogLogger(logHandler, slog.LevelWarn),
		// No WriteTimeout: it would cut off long downloads and streams.
		// Each route has its own upstream timeout instead.
	}
	admin := &http.Server{
		Addr:              cfg.AdminAddr,
		Handler:           adminMux(m, handler),
		ReadHeaderTimeout: 10 * time.Second,
	}

	// Bind both listeners before announcing anything, so a port clash fails
	// fast instead of halfway through startup.
	ln, err := net.Listen("tcp", cfg.ListenAddr)
	if err != nil {
		return err
	}
	adminLn, err := net.Listen("tcp", cfg.AdminAddr)
	if err != nil {
		ln.Close()
		return err
	}

	if !isLoopback(adminLn.Addr()) {
		log.Warn("admin server is reachable from the network and has no authentication; "+
			"pprof and metrics are exposed. Bind admin_addr to 127.0.0.1 unless that's intended",
			"admin", adminLn.Addr().String())
	}

	serveErr := make(chan error, 2)
	go func() {
		if cfg.TLSCertFile != "" {
			serveErr <- srv.ServeTLS(ln, cfg.TLSCertFile, cfg.TLSKeyFile)
			return
		}
		serveErr <- srv.Serve(ln)
	}()
	go func() { serveErr <- admin.Serve(adminLn) }()
	log.Info("proxy started", "listen", ln.Addr().String(), "admin", adminLn.Addr().String(),
		"tls", cfg.TLSCertFile != "", "routes", len(cfg.Routes))

	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, syscall.SIGHUP, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigs)

	for {
		select {
		case err := <-serveErr:
			if !errors.Is(err, http.ErrServerClosed) {
				return err
			}

		case sig := <-sigs:
			if sig == syscall.SIGHUP {
				reload(*configPath, cfg, handler, m, log)
				continue
			}
			log.Info("shutting down", "signal", sig.String(), "drain_timeout", cfg.DrainTimeout.Duration)
			return shutdown(srv, admin, handler, cfg.DrainTimeout.Duration, log)
		}
	}
}

func reload(path string, running *config.Config, h *proxy.Handler, m *metrics.Metrics, log *slog.Logger) {
	next, err := config.Load(path)
	if err != nil {
		// Handler.Reload counts its own failures; this one never got that far.
		m.ReloadFailures.Add(1)
	} else {
		err = h.Reload(next)
	}
	if err != nil {
		log.Error("config reload failed, keeping the current config", "err", err)
		return
	}
	// The listeners are already bound, so address changes need a restart.
	if next.ListenAddr != running.ListenAddr || next.AdminAddr != running.AdminAddr {
		log.Warn("listen_addr and admin_addr changes only take effect after a restart")
	}
	log.Info("config reloaded", "routes", len(next.Routes))
}

// shutdown stops accepting connections, stops background workers, then waits
// up to drain for in-flight requests to finish.
func shutdown(srv, admin *http.Server, h *proxy.Handler, drain time.Duration, log *slog.Logger) error {
	ctx, cancel := context.WithTimeout(context.Background(), drain)
	defer cancel()

	// Close stops health checks and the limiter's reaper. Requests in
	// flight keep the backends they already picked, so they finish normally.
	h.Close()

	err := srv.Shutdown(ctx)
	if errors.Is(err, context.DeadlineExceeded) {
		log.Warn("drain timeout reached, closing remaining connections")
		srv.Close()
	}
	_ = admin.Shutdown(ctx)
	if err == nil {
		log.Info("all requests drained, bye")
	}
	return nil
}

func adminMux(m *metrics.Metrics, h *proxy.Handler) *http.ServeMux {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", m.Handler())
	mux.HandleFunc("GET /upstreams", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		_ = enc.Encode(h.Upstreams())
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Write([]byte("ok\n"))
	})

	// Registered by hand so pprof never ends up on the public listener.
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	return mux
}

func isLoopback(a net.Addr) bool {
	tcp, ok := a.(*net.TCPAddr)
	return ok && tcp.IP.IsLoopback()
}
